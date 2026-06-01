# sensor-anomaly-pipeline

real-time pipeline that reads sensor data from kafka, runs it through spark streaming, and flags anything that looks weird using z-score detection

---

## what it does

- **producer** sends fake sensor readings (temp, pressure, humidity) to kafka every second
- **spark** reads those readings in micro-batches and computes rolling z-scores per sensor
- anything past z=2.5 gets flagged as an anomaly and written to a separate kafka topic
- **consumer** reads the alerts topic and prints them in readable format

producer randomly injects obvious spikes every ~20 messages so you can verify the detector is actually catching things

---

## how to run it

**step 1 -- start kafka**
```bash
docker-compose up -d
```
wait like 15 seconds for kafka to fully start

**step 2 -- install deps**
```bash
pip install -r requirements.txt
```

**step 3 -- open 3 terminals**

terminal 1 (producer):
```bash
python producer/sensor_producer.py
```

terminal 2 (spark detector):
```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark/anomaly_detector.py
```

terminal 3 (watch alerts):
```bash
python consumer/alert_consumer.py
```

---

## project structure

```
sensor-anomaly-pipeline/
├── producer/
│   └── sensor_producer.py     # generates and sends sensor data to kafka
├── spark/
│   └── anomaly_detector.py    # spark streaming job, does the detection
├── consumer/
│   └── alert_consumer.py      # reads and prints alerts from kafka
├── docker-compose.yml         # kafka + zookeeper setup
├── requirements.txt
└── README.md
```

---

## how detection works

for each micro-batch (every 10 seconds), spark:
1. computes the mean and std dev of each sensor metric across the batch
2. calculates a z-score for each individual reading
3. if any metric is more than 2.5 standard deviations from the mean, its flagged
4. flagged rows get written to the `anomaly-alerts` kafka topic

you can tune the threshold in `anomaly_detector.py` by changing `Z_SCORE_THRESHOLD`

---

## requirements

- docker + docker-compose
- python 3.8+
- java 8 or 11 (needed for spark)
- apache spark 3.5.0 installed locally (or use the jar via spark-submit --packages)
