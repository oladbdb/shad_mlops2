import json
import os
import uuid

import matplotlib.pyplot as plt
import pandas as pd
import psycopg2
import streamlit as st
from kafka import KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BROKERS",
    os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
)

KAFKA_TRANSACTIONS_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    os.getenv("KAFKA_TRANSACTIONS_TOPIC", "transactions"),
)

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "fraud_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "fraud_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "fraud_pass")


def load_file(uploaded_file):
    try:
        return pd.read_csv(uploaded_file)
    except Exception as exc:
        st.error(f"Ошибка загрузки файла: {exc}")
        return None


def prepare_row_for_json(row):
    row_dict = row.to_dict()

    clean_row = {}

    for key, value in row_dict.items():
        if pd.isna(value):
            clean_row[key] = None
        else:
            clean_row[key] = value

    return clean_row


def send_to_kafka(df, topic, bootstrap_servers):
    try:
        producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda value: json.dumps(
                value,
                ensure_ascii=False,
                default=str,
            ).encode("utf-8"),
            security_protocol="PLAINTEXT",
        )

        progress_bar = st.progress(0)
        status_text = st.empty()

        total_rows = len(df)

        if total_rows == 0:
            st.warning("CSV-файл пустой.")
            return False

        for current_number, (_, row) in enumerate(df.iterrows(), start=1):
            transaction_id = str(uuid.uuid4())

            message = {
                "transaction_id": transaction_id,
                "data": prepare_row_for_json(row),
            }

            producer.send(
                topic,
                value=message,
            )

            if current_number % 100 == 0 or current_number == total_rows:
                progress_bar.progress(current_number / total_rows)
                status_text.write(
                    f"Отправлено транзакций: {current_number} из {total_rows}"
                )

        producer.flush()

        return True

    except Exception as exc:
        st.error(f"Ошибка отправки данных в Kafka: {exc}")
        return False


def get_db_connection():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        database=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def load_fraud_transactions(limit=10):
    conn = get_db_connection()

    query = """
        SELECT
            transaction_id,
            score,
            fraud_flag,
            us_state,
            merch,
            cat_id,
            created_at
        FROM scores
        WHERE fraud_flag = 1
        ORDER BY created_at DESC
        LIMIT %s;
    """

    df = pd.read_sql(query, conn, params=(limit,))
    conn.close()

    return df


def load_scores(limit=100):
    conn = get_db_connection()

    query = """
        SELECT
            transaction_id,
            score,
            fraud_flag,
            us_state,
            merch,
            cat_id,
            created_at
        FROM scores
        ORDER BY created_at DESC
        LIMIT %s;
    """

    df = pd.read_sql(query, conn, params=(limit,))
    conn.close()

    return df


def render_results():
    st.header("📊 Результаты скоринга")

    try:
        fraud_df = load_fraud_transactions(limit=10)
        score_df = load_scores(limit=100)

    except Exception as exc:
        st.error(f"Ошибка подключения к PostgreSQL или чтения данных: {exc}")
        return

    st.subheader("Последние 10 фродовых транзакций")

    if fraud_df.empty:
        st.info("Пока нет записей с fraud_flag == 1.")
    else:
        st.dataframe(
            fraud_df,
            use_container_width=True,
        )

    st.subheader("Гистограмма скоров последних 100 транзакций")

    if score_df.empty:
        st.info("Пока нет записей в базе для построения гистограммы.")
    else:
        fig, ax = plt.subplots()

        ax.hist(
            score_df["score"],
            bins=40,
        )

        ax.set_title("Распределение скоров")
        ax.set_xlabel("Score")
        ax.set_ylabel("Количество транзакций")
        ax.grid(True)

        st.pyplot(fig)

        with st.expander("Показать последние 100 транзакций"):
            st.dataframe(
                score_df,
                use_container_width=True,
            )


if "uploaded_files" not in st.session_state:
    st.session_state.uploaded_files = {}


st.set_page_config(
    page_title="Fraud Detector UI",
    layout="wide",
)

st.title("Fraud Detector")
st.caption("Загрузка транзакций в Kafka и просмотр результатов скоринга из PostgreSQL")


tab_send, tab_results = st.tabs(
    [
        "📤 Отправка транзакций",
        "📊 Результаты",
    ]
)


with tab_send:
    st.header("Отправка CSV-файла в Kafka")

    st.write(f"Kafka broker: `{KAFKA_BOOTSTRAP_SERVERS}`")
    st.write(f"Kafka topic: `{KAFKA_TRANSACTIONS_TOPIC}`")

    uploaded_file = st.file_uploader(
        "Загрузите CSV-файл с транзакциями",
        type=["csv"],
    )

    if uploaded_file and uploaded_file.name not in st.session_state.uploaded_files:
        df = load_file(uploaded_file)

        st.session_state.uploaded_files[uploaded_file.name] = {
            "status": "Загружен",
            "df": df,
        }

        if df is not None:
            st.success(f"Файл `{uploaded_file.name}` успешно загружен.")
            st.write(f"Количество строк: `{len(df)}`")

    if st.session_state.uploaded_files:
        st.subheader("Загруженные файлы")

        for file_name, file_data in st.session_state.uploaded_files.items():
            cols = st.columns([4, 2, 2])

            with cols[0]:
                st.markdown(f"**Файл:** `{file_name}`")
                st.markdown(f"**Статус:** `{file_data['status']}`")

                if file_data["df"] is not None:
                    st.markdown(f"**Строк:** `{len(file_data['df'])}`")

            with cols[1]:
                if file_data["df"] is not None:
                    with st.expander("Первые строки"):
                        st.dataframe(
                            file_data["df"].head(10),
                            use_container_width=True,
                        )

            with cols[2]:
                if st.button(
                    f"Отправить",
                    key=f"send_{file_name}",
                ):
                    if file_data["df"] is None:
                        st.error("Файл не содержит данных.")
                    else:
                        with st.spinner("Отправка транзакций в Kafka..."):
                            success = send_to_kafka(
                                file_data["df"],
                                KAFKA_TRANSACTIONS_TOPIC,
                                KAFKA_BOOTSTRAP_SERVERS,
                            )

                        if success:
                            st.session_state.uploaded_files[file_name][
                                "status"
                            ] = "Отправлен"
                            st.success("Данные успешно отправлены в Kafka.")
                            st.rerun()


with tab_results:
    if st.button("Посмотреть результаты"):
        render_results()
    else:
        st.info("Нажми кнопку, чтобы загрузить результаты из PostgreSQL.")