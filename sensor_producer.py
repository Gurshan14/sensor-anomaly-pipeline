import json
import time
import random
from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "sensor-readings"

SENSOR_IDS = ["sensor-001", "sensor-002", "sensor-003", "sensor-004", "sensor-005"]

TEMP_RANGE = (15.0, 35.0)
PRESSURE_RANGE = (950.0, 1050.0)
HUMIDITY_RANGE = (20.0, 80.0)

print("starting producer")

def make_producer():
    while True:
        try:
            p = KafkaProducer(
                bootstrap_servers=KAFKA_BROKER,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=3
            )
            return p
        except Exception as e:
            print(f"cant connect yet: {e}")
            time.sleep(3)

def generate_reading(sensor_id, force_anomaly=False):
    ts = time.time()

    if force_anomaly:
        t = random.choice(["temp_spike", "pressure_drop", "humidity_spike"])
        print(f"injecting {t} on {sensor_id}")

        if t == "temp_spike":
            return {"sensor_id": sensor_id, "timestamp": ts,
                    "temperature": random.uniform(70.0, 100.0),
                    "pressure": random.uniform(*PRESSURE_RANGE),
                    "humidity": random.uniform(*HUMIDITY_RANGE),
                    "anomaly_injected": True}
        elif t == "pressure_drop":
            return {"sensor_id": sensor_id, "timestamp": ts,
                    "temperature": random.uniform(*TEMP_RANGE),
                    "pressure": random.uniform(800.0, 880.0),
                    "humidity": random.uniform(*HUMIDITY_RANGE),
                    "anomaly_injected": True}
        else:
            return {"sensor_id": sensor_id, "timestamp": ts,
                    "temperature": random.uniform(*TEMP_RANGE),
                    "pressure": random.uniform(*PRESSURE_RANGE),
                    "humidity": random.uniform(95.0, 100.0),
                    "anomaly_injected": True}

    return {
        "sensor_id": sensor_id,
        "timestamp": ts,
        "temperature": random.uniform(*TEMP_RANGE) + random.gauss(0, 0.5),
        "pressure": random.uniform(*PRESSURE_RANGE) + random.gauss(0, 2.0),
        "humidity": random.uniform(*HUMIDITY_RANGE) + random.gauss(0, 1.0),
        "anomaly_injected": False
    }

def run():
    producer = make_producer()
    count = 0

    while True:
        for sid in SENSOR_IDS:
            inject = random.random() < 0.05
            reading = generate_reading(sid, force_anomaly=inject)

            f = producer.send(TOPIC, value=reading, key=sid.encode())
            try:
                f.get(timeout=5)
                count += 1
                if count % 100 == 0:
                    print(f"{count} msgs sent")
            except Exception as e:
                print(f"failed sending {sid}: {e}")

        time.sleep(1)

if __name__ == "__main__":
    run()
