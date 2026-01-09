# 📰 Real-Time RSS News Aggregator

<div align="center">

![Python](https://img.shields.io/badge/Python-3.9%2B-blue?style=for-the-badge&logo=python)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-231F20?style=for-the-badge&logo=apachekafka)
![Redis](https://img.shields.io/badge/Redis-DC382D?style=for-the-badge&logo=redis)
![Streamlit](https://img.shields.io/badge/Streamlit-FF4B4B?style=for-the-badge&logo=streamlit)
![Docker](https://img.shields.io/badge/Docker-2496ED?style=for-the-badge&logo=docker)

A powerful, real-time news aggregation and summarization engine. It ingests global news via RSS, streams them through Kafka, aggregates trending topics, and provides AI-powered summaries via a sleek Streamlit dashboard.

</div>

---

## 🚀 Features

- **📡 Multi-Source Ingestion**: Polls major global RSS feeds (CNN, BBC, Reuters, etc.) in real-time.
- **🔄 Intelligent Deduplication**: Uses a persistent SQLite backend to ensure you never see the same news twice.
- **⚡ Real-Time Streaming**: Built on an event-driven architecture using Apache Kafka.
- **📊 Trend Analysis**: Aggregates keyword frequencies to identify trending topics instantly.
- **🤖 AI Summarization**: Automatically generates concise summaries for trending keywords.
- **🖥️ Live Dashboard**: Interactive Streamlit UI to visualize trends and read summaries.

## 🏗️ Architecture

The system follows a modern event-driven microservices pattern:

1.  **RSS Producer** (`rss_producer.py`): Polls RSS feeds and publishes new articles to a Kafka topic.
2.  **Aggregator Worker** (`aggregator_consumer.py`): Consumes articles, calculates keyword frequencies, and updates Redis.
3.  **Summarizer Worker** (`summarizer_worker.py`): Detects top trends and generates summaries using LLMs.
4.  **Frontend** (`streamlit_app.py`): Real-time dashboard reading from Redis to display insights.

## 🛠️ Prerequisites

- **Python 3.9+**
- **Docker & Docker Compose** (for Kafka, Zookeeper, MinIO, Postgres)
- **Redis** (Required for the dashboard and aggregator)

## 📦 Installation

1.  **Clone the repository:**
    ```bash
    git clone https://github.com/yourusername/rss-news-aggregator.git
    cd rss-news-aggregator
    ```

2.  **Install Dependencies:**
    ```bash
    pip install -r requirements.txt
    # Note: The producer requires confluent-kafka, installing it explicitly is recommended
    pip install confluent-kafka
    ```

3.  **Start Infrastructure (Kafka, Zookeeper, etc.):**
    ```bash
    docker-compose up -d
    ```

4.  **Start Redis:**
    Since Redis is not in the provided `docker-compose.yml`, run it separately:
    ```bash
    docker run -d -p 6379:6379 --name redis redis:7
    ```

## 🚀 Usage

Open separate terminals to run the pipeline components:

### 1. Start the Producer
Polls feeds and sends data to Kafka.
```bash
python rss_producer.py
```

### 2. Start the Consumer / Aggregator
(Optional: Run the raw consumer to see messages)
```bash
python consumer.py
```
*Note: Run `aggregator_consumer.py` and `summarizer_worker.py` to populate the dashboard data.*

### 3. Launch the Dashboard
Visualize the data in your browser.
```bash
streamlit run streamlit_app.py
```

## ⚙️ Configuration

The application is configurable via environment variables or a `.env` file. Key variables include:

| Variable | Description | Default |
| :--- | :--- | :--- |
| `KAFKA_BOOTSTRAP_SERVERS` | Kafka broker address | `localhost:29092` |
| `KAFKA_TOPIC` | Topic for raw RSS data | `rss.raw` |
| `POLL_INTERVAL_SECONDS` | Interval between RSS polls | `30` |
| `REDIS_URL` | Redis connection URL | `redis://localhost:6379` |
| `SQLITE_DB` | Path to deduplication DB | `rss_seen.db` |

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.
