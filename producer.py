from kafka import KafkaProducer
import json, time, requests
from datetime import datetime

API_KEY = "cedcfe06226327c97d9f1073d80ebdcb"  
CITY = "Chennai"
URL = f"http://api.openweathermap.org/data/2.5/weather?q={CITY}&appid={API_KEY}&units=metric"

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

while True:
    try:
        response = requests.get(URL)
        data = response.json()

        if data.get("main"):
            weather_data = {
                "timestamp": datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
                "temperature": data["main"]["temp"],
                "humidity": data["main"]["humidity"],
                "city": data["name"]
            }

            producer.send('realtime-data', weather_data)
            print("Sent:", weather_data)

        else:
            print("Error fetching data:", data)

    except Exception as e:
        print("Request error:", e)

    time.sleep(1)
