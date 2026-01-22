import json
import time
import requests
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

API_KEY = "61dd6e2b26524396a2144849262101"
CITY = "Chennai"
URL = f"http://api.weatherapi.com/v1/current.json?key={API_KEY}&q={CITY}&aqi=no"

while True:
    try:
        producer = KafkaProducer(
            bootstrap_servers=['kafka:9092'],
            value_serializer=lambda x: json.dumps(x).encode('utf-8')
        )

        print("Producer connected to Kafka")
        break
    except NoBrokersAvailable:
        print("Kafka broker not available. Retrying...")
        time.sleep(5)
while True:
    try:
        response = requests.get(URL)
        data = response.json()
        
        producer.send('weather', value=data)
        producer.flush()
        time.sleep(10)

    except Exception as e:
        print("Producer error: ", e)