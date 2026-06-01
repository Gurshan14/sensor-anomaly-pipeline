import json
import time
from kafka import KafkaConsumer
from datetime import datetime

KAFKA_BROKER = "localhost:9092"
ALERT_TOPIC = "anomaly-alerts"

print("listening for alerts...")

def make_consumer():
    while True:
        try:
            c = KafkaConsumer(
                ALERT_TOPIC,
                bootstrap_servers=KAFKA_BROKER,
                value_deserializer=lambda v: json.loads(v.decode("utf-8")),
                auto_offset_reset="latest",
                group_id="alert-consumer-group",
                enable_auto_commit=True
            )
            return c
        except Exception as e:
            print(f"retrying... ({e})")
            time.sleep(3)

def format_alert(alert):
    ts = datetime.fromtimestamp(alert.get("timestamp", 0)).strftime("%H:%M:%S")
    sensor = alert.get("sensor_id", "???")
    detected = alert.get("detected_at", "?")

    lines = [f"[{detected}]  {sensor}  (reading @ {ts})"]

    for metric, unit in [("temperature", "°C"), ("pressure", "hPa"), ("humidity", "%")]:
        val = alert.get(metric)
        z = alert.get(f"{metric[:4]}_z" if metric != "humidity" else "humidity_z", 0)
        if val:
            flag = "  <-- FLAGGED" if z and z > 2.5 else ""
            lines.append(f"   {metric}: {val:.2f}{unit}  z={z:.2f}{flag}")

    if alert.get("anomaly_injected"):
        lines.append("   (injected -- caught correctly)")

    return "\n".join(lines)

def run():
    consumer = make_consumer()
    total = 0

    for msg in consumer:
        alert = msg.value
        if not alert:
            continue
        total += 1
        print(f"\n{'='*50}")
        print(format_alert(alert))
        print(f"total alerts: {total}")

if __name__ == "__main__":
    run()
