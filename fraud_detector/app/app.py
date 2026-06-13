import json
import logging
import os
import sys
from pathlib import Path

import pandas as pd
from confluent_kafka import Consumer, Producer
from prometheus_client import start_http_server, Summary, Counter, Histogram, Gauge

sys.path.append(os.path.abspath("./src"))

from preprocessing import load_preprocessor_artifacts, run_preproc
from scorer import make_pred


LOG_DIR = Path("/app/logs")
LOG_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
    handlers=[
        logging.FileHandler("/app/logs/service.log"),
        logging.StreamHandler(),
    ],
)

logger = logging.getLogger(__name__)


KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TRANSACTIONS_TOPIC = os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions")
SCORING_TOPIC = os.getenv("KAFKA_SCORING_TOPIC", "scoring")

PREPROCESSOR_PATH = os.getenv(
    "PREPROCESSOR_PATH",
    "./artifacts/preprocessor.pkl",
)

FRAUD_THRESHOLD = float(os.getenv("FRAUD_THRESHOLD", "0.98"))


PROCESSING_TIME = Summary(
    "transaction_processing_seconds",
    "Время обработки транзакции",
)

TRANSACTION_COUNT = Counter(
    "transactions_total",
    "Общее количество обработанных транзакций",
)

FRAUD_TRANSACTION_COUNT = Counter(
    "fraud_transactions_total",
    "Количество транзакций с fraud_flag = 1",
)

FRAUD_SCORE = Histogram(
    "fraud_score",
    "Распределение скоров мошенничества",
    buckets=[i / 50.0 for i in range(51)],
)

FRAUD_RATIO = Gauge(
    "fraud_ratio",
    "Доля мошеннических транзакций среди обработанных",
)


class ProcessingService:
    def __init__(self):
        self.consumer_config = {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "ml-scorer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": True,
        }

        self.producer_config = {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        }

        self.consumer = Consumer(self.consumer_config)
        self.consumer.subscribe([TRANSACTIONS_TOPIC])

        self.producer = Producer(self.producer_config)

        logger.info("Loading preprocessing artifacts...")
        self.preprocessor_artifacts = load_preprocessor_artifacts(PREPROCESSOR_PATH)
        logger.info("Preprocessing artifacts loaded successfully")

        self.total_transactions = 0
        self.fraud_transactions = 0

        start_http_server(8000)
        logger.info("Prometheus metrics are available on port 8000")
        logger.info("Subscribed to Kafka topic: %s", TRANSACTIONS_TOPIC)

    @staticmethod
    def _delivery_report(err, msg):
        if err is not None:
            logger.error("Kafka delivery failed: %s", err)
        else:
            logger.debug(
                "Message delivered to %s [%s]",
                msg.topic(),
                msg.partition(),
            )

    @staticmethod
    def _extract_transaction(raw_message: dict):

        transaction_id = raw_message.get("transaction_id")

        transaction_data = raw_message.get("data")

        if transaction_data is None:
            transaction_data = {
                key: value
                for key, value in raw_message.items()
                if key != "transaction_id"
            }

        if transaction_id is None:
            transaction_id = transaction_data.get("transaction_id")

        if transaction_id is None:
            raise ValueError("Message does not contain transaction_id")

        return transaction_id, transaction_data

    @PROCESSING_TIME.time()
    def process_message(self, msg):
        try:
            raw_message = json.loads(msg.value().decode("utf-8"))

            transaction_id, transaction_data = self._extract_transaction(raw_message)

            us_state = transaction_data.get("us_state")
            merch = transaction_data.get("merch")
            cat_id = transaction_data.get("cat_id")

            input_df = pd.DataFrame([transaction_data])

            logger.info("Processing transaction_id=%s", transaction_id)

            processed_df = run_preproc(
                input_df,
                self.preprocessor_artifacts,
            )

            score = make_pred(processed_df)
            score = float(score)

            fraud_flag = int(score > FRAUD_THRESHOLD)

            TRANSACTION_COUNT.inc()
            FRAUD_SCORE.observe(score)

            self.total_transactions += 1

            if fraud_flag == 1:
                self.fraud_transactions += 1
                FRAUD_TRANSACTION_COUNT.inc()

            FRAUD_RATIO.set(
                self.fraud_transactions / self.total_transactions
            )

            result = {
                "transaction_id": str(transaction_id),
                "score": score,
                "fraud_flag": fraud_flag,
                "us_state": us_state,
                "merch": merch,
                "cat_id": cat_id,
            }

            self.producer.produce(
                SCORING_TOPIC,
                value=json.dumps(result, ensure_ascii=False).encode("utf-8"),
                callback=self._delivery_report,
            )

            self.producer.poll(0)

            logger.info(
                "Scored transaction_id=%s score=%.6f fraud_flag=%s",
                transaction_id,
                score,
                fraud_flag,
            )

            return True

        except Exception as e:
            logger.exception("Error processing message: %s", e)
            return False

    def process_messages(self):
        logger.info("Kafka ML scoring service started")

        try:
            while True:
                msg = self.consumer.poll(1.0)

                if msg is None:
                    continue

                if msg.error():
                    logger.error("Kafka error: %s", msg.error())
                    continue

                self.process_message(msg)

        finally:
            logger.info("Closing Kafka consumer and producer")
            self.consumer.close()
            self.producer.flush()


if __name__ == "__main__":
    logger.info("Starting Kafka ML scoring service...")

    service = ProcessingService()

    try:
        service.process_messages()
    except KeyboardInterrupt:
        logger.info("Service stopped by user")