# Real-Time Traffic Data Pipeline (Kafka to Snowflake)

    This project implements a real-time traffic data ingestion pipeline using Apache Kafka, Docker, and Snowflake.

    Live traffic data is fetched from the TomTom Traffic API, streamed through Kafka, and continuously stored in a Snowflake data warehouse for downstream analytics.

## Tech Stack

    Apache Kafka – Real-time data streaming

    Zookeeper – Kafka coordination

    Docker & Docker Compose – Containerized deployment

    Python – Producer & consumer logic

    Snowflake – Cloud data warehouse

    TomTom Traffic API – Live traffic data source

## Services Overview
    Zookeeper

    Manages Kafka metadata and broker coordination

    Port: 2181

    Kafka Broker

    Handles message streaming

    Port: 9092

    Topic used: traffic

    Producer (Python)

    Fetches live traffic data every 5 seconds

    Publishes data to Kafka topic

    Consumer (Python)

    Consumes Kafka messages

    Parses traffic metrics

    Inserts records into Snowflake