# Real-Time Traffic Data Pipeline: TomTom API, Kafka, Docker, and Snowflake

This repository contains a small streaming pipeline that polls the TomTom Traffic Flow API, publishes the response to a Kafka topic, and consumes messages into a Snowflake table.

## Architecture

```text
TomTom Traffic Flow API
          |
          v
  Python traffic_producer
          |
          v
   Kafka topic: traffic
          |
          v
  Python traffic_consumer
          |
          v
 Snowflake: traffic_data
```

The Compose configuration defines ZooKeeper, Kafka, a producer container, and a consumer container. The Python clients use the internal broker address `kafka:9092`.

## Components

### Producer — `traffic_producer.py`

- Builds a TomTom Traffic Flow API URL using an API key and coordinates.
- Polls the endpoint repeatedly.
- Serializes each JSON response and publishes it to the `traffic` topic.
- Waits five seconds between polling attempts.

### Consumer — `traffic_consumer.py`

- Subscribes to the `traffic` topic using consumer group `traffic-group`.
- Connects to Snowflake.
- Creates `traffic_data` if it does not exist.
- Inserts `currentSpeed`, `freeFlowSpeed`, `confidence`, and `roadClosure` values from `flowSegmentData`, along with a default timestamp.

## Technology

- Python
- Apache Kafka and ZooKeeper
- Docker Compose
- `kafka-python`
- Requests
- Snowflake Connector for Python
- TomTom Traffic Flow API

## Prerequisites

- Docker Engine and Docker Compose v2
- TomTom API key
- Snowflake account, warehouse, database, schema, and credentials
- Network access to the TomTom API and Snowflake

## Configure credentials first

The current source contains placeholder values for the TomTom API key and Snowflake credentials. Replace them before running. Do not commit real keys or passwords. A safer implementation reads them from environment variables or a secrets manager.

The producer coordinates are currently set to `12.9716, 77.5946`; change them to the location you want to monitor.

## Build and start the pipeline

```bash
git clone https://github.com/KARTHIKEYAN-GHOST/Real_Time_Traffic_Data_Pipeline_from_Kafka_to_Snowflake_using_Docker.git
cd Real_Time_Traffic_Data_Pipeline_from_Kafka_to_Snowflake_using_Docker

docker compose up --build
```

The Compose file starts ZooKeeper, Kafka, and the producer/consumer containers. View service status and logs in another terminal:

```bash
docker compose ps
docker compose logs -f kafka
docker compose logs -f producer
docker compose logs -f consumer
```

Stop the pipeline with:

```bash
docker compose down
```

## Important Dockerfile detail

The repository's build file is named `dockerfile` in lowercase, while Docker's default build filename is `Dockerfile`. On case-sensitive filesystems, `docker compose up --build` may fail to find it. Either rename the file to `Dockerfile` or set `dockerfile: dockerfile` under the `build` configuration for both producer and consumer services.

## Running scripts outside Docker

The scripts currently use `kafka:9092`, which resolves inside the Compose network. If running them directly on the host, configure a host-accessible Kafka listener and update the bootstrap server accordingly.

## Current limitations

- The compose file uses Python 3.8 in the image. Check whether the pinned/current Snowflake Connector and other dependencies still support that Python version; consider upgrading the base image.
- The Compose `depends_on` relationships do not guarantee that Kafka is ready before clients connect. The scripts retry broker connections, but the overall startup sequence should still be tested.
- The scripts use infinite loops and have minimal shutdown/retry handling.
- The consumer opens a Snowflake connection once and does not include a complete reconnection strategy.
- No schema evolution, dead-letter topic, checkpointing strategy, or automated integration tests are included.
- This is a learning pipeline, not a production-grade streaming platform.
