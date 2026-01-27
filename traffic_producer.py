import json
import time
import requests
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

API_KEY = "API_KEY"
LAT = "12.9716"
LON = "77.5946"
URL = f"https://api.tomtom.com/traffic/services/4/flowSegmentData/absolute/10/json?point={LAT},{LON}&key={API_KEY}"

TOPIC = "traffic"

while True:
    try:
        producer = KafkaProducer(
            bootstrap_servers=["kafka:9092"],
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
        )
        print("Kafka Producer connected")
        break
    except NoBrokersAvailable:
        print("Kafka not ready, retrying...")
        time.sleep(5)

while True:
    try:
        response = requests.get(URL)
        data = response.json()

        producer.send(TOPIC, value=data)
        producer.flush()

        print("Sent traffic data")
        time.sleep(5)

    except Exception as e:
        print("Producer error:", e)
        time.sleep(5)
