import json
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable
import snowflake.connector
import os

SNOWFLAKE_CONFIG = {
    "user": "USERNAME",
    "password": "PASSWORD",
    "account": "ACCOUNT_ID",
    "warehouse": "WAREHOUSE_NAME",
    "database": "DATABASE_NAME",
    "schema": "SCHEMA_NAME"
}

TOPIC = "traffic"

while True:
    try:
        consumer = KafkaConsumer(
            TOPIC,
            bootstrap_servers=["kafka:9092"],
            value_deserializer=lambda x: json.loads(x.decode("utf-8")),
            auto_offset_reset="earliest",
            group_id="traffic-group"
        )
        print("Kafka Consumer connected")
        break
    except NoBrokersAvailable:
        print("Kafka not ready, retrying...")
        time.sleep(5)

while True:
    try:
        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        cur = conn.cursor()
        print("Connected to Snowflake")
        break
    except Exception as e:
        print("Snowflake not ready:", e)
        time.sleep(5)

cur.execute("""
CREATE TABLE IF NOT EXISTS traffic_data (
    id INTEGER AUTOINCREMENT,
    current_speed FLOAT,
    free_flow_speed FLOAT,
    confidence FLOAT,
    road_closure BOOLEAN,
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
)""")

for message in consumer:
    try:
        data = message.value
        flow = data["flowSegmentData"]

        cur.execute(
            """
            INSERT INTO traffic_data
            (current_speed, free_flow_speed, confidence, road_closure)
            VALUES (%(cs)s, %(ffs)s, %(conf)s, %(closed)s)
            """,
            {
                "cs": flow["currentSpeed"],
                "ffs": flow["freeFlowSpeed"],
                "conf": flow["confidence"],
                "closed": flow["roadClosure"]
            }
        )

        print("Inserted traffic data into Snowflake")

    except Exception as e:
        print("Insert error:", e)
