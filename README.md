# Shad MTS MLOps Project 2

Это учебный проект построения системы обнаружения мошеннических транзакций на основе потоковых данных с использованием Kafka, PostgreSQL, Streamlit UI, Grafana и ML-модели CatBoost.

Проект реализует полный цикл обработки данных: загрузку транзакций из CSV-файла, отправку сообщений в Kafka, предобработку данных, инференс модели, сохранение результатов скоринга в PostgreSQL и визуализацию результатов в Streamlit и Grafana.

Датасет можно найти [здесь](https://www.kaggle.com/competitions/teta-ml-1-2025/data).

---

## Архитектура

Проект состоит из следующих сервисов:

| Сервис             | Описание                                                                     |
| ------------------ | ---------------------------------------------------------------------------- |
| **Kafka**          | Шина сообщений для потоковой передачи данных между компонентами              |
| **Zookeeper**      | Управление кластером Kafka                                                   |
| **Kafka UI**       | Веб-интерфейс для мониторинга Kafka-топиков                                  |
| **fraud_detector** | Микросервис, выполняющий предобработку транзакций и инференс модели CatBoost |
| **scoring_writer** | Kafka-consumer, сохраняющий результаты скоринга в PostgreSQL                 |
| **PostgreSQL**     | Хранилище результатов скоринга и аналитических полей                         |
| **interface**      | Streamlit UI для загрузки CSV-файлов и просмотра результатов                 |
| **Prometheus**     | Система мониторинга и сбора метрик                                           |
| **Grafana**        | Визуализация метрик и построение дашбордов                                   |
| **Node Exporter**  | Сбор системных метрик: CPU, RAM, диск, сеть                                  |

---

## Структура проекта

```text
.
├── fraud_detector/           # Микросервис скоринга транзакций
│   ├── app/
│   ├── artifacts/
│   ├── models/
│   ├── src/
│   ├── Dockerfile
│   └── requirements.txt
├── interface/                # Веб-интерфейс Streamlit
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
├── scoring_writer/           # Сервис записи результатов в PostgreSQL
│   ├── app.py
│   ├── Dockerfile
│   └── requirements.txt
├── prometheus/               # Конфигурация Prometheus
│   └── prometheus.yml
├── grafana/                  # Конфигурация и дашборды Grafana
│   ├── provisioning/
│   └── dashboards/
├── docker-compose.yaml       # Основной файл Docker Compose
├── .env.example              # Пример файла переменных окружения
├── .gitignore                # Игнорирование приватных и ненужных файлов
└── README.md                 # Readme файл
```

---

## Реализованная функциональность

### 1. Потоковая загрузка транзакций

Через Streamlit UI можно загрузить CSV-файл с транзакциями. Каждая строка файла отправляется отдельным сообщением в Kafka-топик `transactions`.

Для каждой транзакции формируется уникальный `transaction_id`, который затем используется для связи входных данных, результата скоринга и записи в PostgreSQL.

### 2. Предобработка и инференс модели

Сервис `fraud_detector` читает сообщения из Kafka-топика `transactions`, выполняет предобработку данных и применяет CatBoost-модель.

В проекте используется сохранённый preprocessing и готовая модель, поэтому обучение внутри контейнера не выполняется. Сервис работает только в режиме inference на CPU.

После обработки транзакции сервис рассчитывает:

```text
score
fraud_flag
```

Порог определения фрода:

```text
fraud_flag = 1, если score > 0.98
```

Результат отправляется в Kafka-топик `scoring`.

### 3. Запись результатов в PostgreSQL

Сервис `scoring_writer` читает сообщения из Kafka-топика `scoring` и сохраняет результаты в PostgreSQL.

В таблицу сохраняются не только скор и флаг фрода, но и дополнительные поля для аналитики:

```text
transaction_id
score
fraud_flag
us_state
merch
cat_id
created_at
```

Эти поля используются для построения фильтров и графиков в Grafana.

### 4. Просмотр результатов в Streamlit

В Streamlit UI добавлен раздел просмотра результатов из PostgreSQL.

По кнопке **"Посмотреть результаты"** интерфейс выводит:

* 10 последних транзакций с `fraud_flag == 1`;
* гистограмму распределения скоров последних 100 транзакций.

### 5. Дашборды Grafana

В Grafana добавлен дашборд для анализа результатов скоринга из PostgreSQL.

Реализованы графики:

* плотность распределения скоров;
* TPS обработки транзакций;
* средняя доля фродовых транзакций по категории продукта `cat_id` в последних 1000 транзакциях.

Также добавлены фильтры по:

```text
us_state
merch
```

Пользователь может выбрать конкретный штат или мерчанта, после чего графики перестраиваются по отфильтрованным данным.

### 6. Мониторинг

Prometheus собирает метрики сервисов, а Grafana отображает их в виде дашбордов.

Отслеживаются:

* количество обработанных транзакций;
* распределение скоров;
* время обработки сообщений;
* скорость записи результатов в PostgreSQL;
* системные метрики контейнеров и хоста.

---

## Технологии

* **Python**
* **CatBoost**
* **pandas / numpy**
* **Kafka**
* **PostgreSQL**
* **Streamlit**
* **Docker / Docker Compose**
* **Prometheus**
* **Grafana**
* **Node Exporter**

---

## Как запустить проект

### 1. Клонируйте репозиторий

```bash
git clone https://github.com/oladbdb/shad_mlops2
cd shad_mlops2
```

### 2. Создайте `.env` файл

Скопируйте шаблон `.env.example` в `.env`:

```bash
cp .env.example .env
```

При необходимости измените логины, пароли и параметры подключения.

### 3. Запустите контейнеры

```bash
docker compose up --build -d
```

Убедитесь, что у вас установлены:

* Docker
* Docker Compose

Первый запуск может занять несколько минут, так как образы будут скачаны и собраны.

Проверить состояние контейнеров можно командой:

```bash
docker compose ps
```

Посмотреть логи:

```bash
docker compose logs -f
```

---

## Доступные сервисы

| Сервис           | URL                   |
| ---------------- | --------------------- |
| **Streamlit UI** | http://localhost:8501 |
| **Kafka UI**     | http://localhost:8080 |
| **Prometheus**   | http://localhost:9090 |
| **Grafana**      | http://localhost:3000 |

Данные для входа в Grafana:

```text
login: admin
password: admin
```

PostgreSQL доступен внутри docker-сети:

```text
host: postgres
port: 5432
```

---

## Как использовать

1. Перейдите в браузере по адресу: http://localhost:8501
2. Загрузите CSV-файл с транзакциями.
3. Нажмите кнопку отправки данных в Kafka.
4. Дождитесь обработки транзакций сервисом `fraud_detector`.
5. Нажмите **"Посмотреть результаты"** в Streamlit.
6. Откройте Grafana: http://localhost:3000
7. Перейдите на дашборд Fraud Scoring PostgreSQL Dashboard с результатами скоринга.
8. При необходимости выберите фильтры по `us_state` и `merch`.

---

## Проверка Kafka

Kafka UI доступен по адресу:

```text
http://localhost:8080
```

В проекте используются два основных топика:

| Топик          | Описание                   |
| -------------- | -------------------------- |
| `transactions` | Входной поток транзакций   |
| `scoring`      | Результаты скоринга модели |

---

## Проверка PostgreSQL

Проверить количество записей в таблице `scores`:

```bash
docker compose exec postgres psql -U fraud_user -d fraud_db -c "SELECT COUNT(*) FROM scores;"
```

Посмотреть последние записи:

```bash
docker compose exec postgres psql -U fraud_user -d fraud_db -c "SELECT transaction_id, score, fraud_flag, us_state, merch, cat_id, created_at FROM scores ORDER BY created_at DESC LIMIT 10;"
```

Посмотреть последние фродовые транзакции:

```bash
docker compose exec postgres psql -U fraud_user -d fraud_db -c "SELECT transaction_id, score, fraud_flag, us_state, merch, cat_id, created_at FROM scores WHERE fraud_flag = 1 ORDER BY created_at DESC LIMIT 10;"
```

---

## Таблица PostgreSQL

Таблица `scores` содержит следующие поля:

| Поле             | Тип       | Описание                                     |
| ---------------- | --------- | -------------------------------------------- |
| `id`             | SERIAL    | Уникальный ID записи                         |
| `transaction_id` | TEXT      | Идентификатор транзакции                     |
| `score`          | FLOAT     | Вероятность мошенничества                    |
| `fraud_flag`     | INT       | 1 - мошенничество, 0 - нормальная транзакция |
| `us_state`       | TEXT      | Штат пользователя                            |
| `merch`          | TEXT      | Мерчант                                      |
| `cat_id`         | TEXT      | Категория продукта                           |
| `created_at`     | TIMESTAMP | Дата и время записи результата               |

---

## Grafana

Для доступа к дашбордам Grafana используйте:

```text
http://localhost:3000
```

Данные для входа:

```text
login: admin
password: admin
```

В Grafana доступны дашборды для:

* анализа распределения скорингов модели;
* просмотра TPS обработки транзакций;
* анализа средней доли фродовых транзакций по `cat_id`;
* фильтрации графиков по `us_state` и `merch`;
* мониторинга приложения и системных ресурсов.

Если фильтры в Grafana пустые, сначала загрузите CSV-файл через Streamlit и дождитесь записи данных в PostgreSQL.

---

## Очистка после тестирования

Остановить контейнеры:

```bash
docker compose down
```

Остановить контейнеры и удалить volumes:

```bash
docker compose down -v
```

После удаления volumes данные PostgreSQL, Prometheus и Grafana будут очищены.

