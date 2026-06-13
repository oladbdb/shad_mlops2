import json
import logging
import os
import time

import psycopg2
from confluent_kafka import Consumer
from prometheus_client import start_http_server, Summary, Counter, Histogram


logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
SCORING_TOPIC = os.getenv("KAFKA_SCORING_TOPIC", "scoring")

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "fraud_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "fraud_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "fraud_password")


DB_WRITE_TIME = Summary(
    "scoring_db_write_seconds",
    "Время записи скоринга в БД",
)

SCORING_COUNT = Counter(
    "scorings_total",
    "Общее количество записанных скорингов",
)

DUPLICATE_SCORING_COUNT = Counter(
    "duplicate_scorings_total",
    "Количество повторных скорингов, пропущенных из-за transaction_id",
)

FRAUD_SCORE_HISTOGRAM = Histogram(
    "scoring_fraud_score",
    "Распределение записанных скоров мошенничества",
    buckets=[i / 50.0 for i in range(51)],
)

FRAUD_COUNT = Counter(
    "fraud_detected_total",
    "Количество обнаруженных мошеннических транзакций",
)


def get_db_config():
    return {
        "host": POSTGRES_HOST,
        "port": POSTGRES_PORT,
        "database": POSTGRES_DB,
        "user": POSTGRES_USER,
        "password": POSTGRES_PASSWORD,
    }


def wait_for_db(max_retries=30, delay_seconds=2):
    db_config = get_db_config()

    for attempt in range(1, max_retries + 1):
        try:
            conn = psycopg2.connect(**db_config)
            logger.info("PostgreSQL connection established")
            return conn
        except psycopg2.OperationalError as exc:
            logger.warning(
                "PostgreSQL is not ready yet. Attempt %s/%s. Error: %s",
                attempt,
                max_retries,
                exc,
            )
            time.sleep(delay_seconds)

    raise RuntimeError("Could not connect to PostgreSQL")


def create_table(conn):
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS scores (
                id SERIAL PRIMARY KEY,
                transaction_id TEXT NOT NULL,
                score DOUBLE PRECISION NOT NULL,
                fraud_flag SMALLINT NOT NULL,
                us_state TEXT,
                merch TEXT,
                cat_id TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            );
            """
        )

        cur.execute(
            """
            ALTER TABLE scores
            ADD COLUMN IF NOT EXISTS us_state TEXT;
            """
        )

        cur.execute(
            """
            ALTER TABLE scores
            ADD COLUMN IF NOT EXISTS merch TEXT;
            """
        )

        cur.execute(
            """
            ALTER TABLE scores
            ADD COLUMN IF NOT EXISTS cat_id TEXT;
            """
        )

        cur.execute(
            """
            CREATE UNIQUE INDEX IF NOT EXISTS scores_transaction_id_uindex
            ON scores (transaction_id);
            """
        )

        conn.commit()

    logger.info("Table scores checked or created")


def normalize_message(data):

    if isinstance(data, dict):
        return [data]

    if isinstance(data, list):
        return data

    raise ValueError(f"Unsupported message type: {type(data)}")


def validate_score_data(data):
    required_keys = ["transaction_id", "score", "fraud_flag"]

    missing_keys = [
        key
        for key in required_keys
        if key not in data
    ]

    if missing_keys:
        raise ValueError(f"Missing required keys: {missing_keys}. Data: {data}")

    return {
        "transaction_id": str(data["transaction_id"]),
        "score": float(data["score"]),
        "fraud_flag": int(data["fraud_flag"]),
        "us_state": data.get("us_state"),
        "merch": data.get("merch"),
        "cat_id": data.get("cat_id"),
    }


@DB_WRITE_TIME.time()
def insert_score(conn, data):
    clean_data = validate_score_data(data)

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO scores (
                transaction_id,
                score,
                fraud_flag,
                us_state,
                merch,
                cat_id
            )
            VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT (transaction_id) DO NOTHING
            RETURNING id;
            """,
            (
                clean_data["transaction_id"],
                clean_data["score"],
                clean_data["fraud_flag"],
                clean_data["us_state"],
                clean_data["merch"],
                clean_data["cat_id"],
            ),
        )

        inserted_row = cur.fetchone()
        conn.commit()

    if inserted_row is None:
        DUPLICATE_SCORING_COUNT.inc()
        logger.info(
            "Duplicate transaction skipped: %s",
            clean_data["transaction_id"],
        )
        return False

    SCORING_COUNT.inc()
    FRAUD_SCORE_HISTOGRAM.observe(clean_data["score"])

    if clean_data["fraud_flag"] == 1:
        FRAUD_COUNT.inc()

    logger.info(
        "Inserted score: transaction_id=%s score=%.6f fraud_flag=%s",
        clean_data["transaction_id"],
        clean_data["score"],
        clean_data["fraud_flag"],
    )

    return True


def run_consumer():
    start_http_server(8001)
    logger.info("Prometheus metrics are available on port 8001")

    consumer_config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "scoring-writer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    }

    logger.info(
        "Connecting to Kafka: %s, topic: %s",
        KAFKA_BOOTSTRAP_SERVERS,
        SCORING_TOPIC,
    )

    consumer = Consumer(consumer_config)
    consumer.subscribe([SCORING_TOPIC])

    conn = wait_for_db()
    create_table(conn)

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                logger.error("Kafka error: %s", msg.error())
                continue

            try:
                value_str = msg.value().decode("utf-8")
                raw_data = json.loads(value_str)

                data_items = normalize_message(raw_data)

                for item in data_items:
                    try:
                        insert_score(conn, item)
                    except Exception as item_error:
                        logger.exception(
                            "Error inserting score item: %s. Item: %s",
                            item_error,
                            item,
                        )

            except json.JSONDecodeError as json_error:
                logger.exception("JSON decode error: %s", json_error)

            except Exception as message_error:
                logger.exception("Message processing error: %s", message_error)

    except KeyboardInterrupt:
        logger.info("Scoring writer stopped by user")

    finally:
        consumer.close()
        conn.close()
        logger.info("Kafka consumer and PostgreSQL connection closed")


if __name__ == "__main__":
    logger.info("Starting scoring writer service...")
    run_consumer()