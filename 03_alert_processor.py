
from kafka import KafkaConsumer, KafkaProducer
from configs import kafka_config
import json, time

MY_ID = "oleksiy"
SENSORS_TOPIC = f"building_sensors_{MY_ID}"
TEMP_TOPIC    = f"temperature_alerts_{MY_ID}"
HUM_TOPIC     = f"humidity_alerts_{MY_ID}"
GROUP_ID      = f"alert_proc_{MY_ID}"

MAX_TEMP = 40.0
MAX_HUM  = 80.0
MIN_HUM  = 20.0

BOOTSTRAP = kafka_config['bootstrap_servers'][0]

def make_consumer():
    return KafkaConsumer(
        SENSORS_TOPIC,
        bootstrap_servers=BOOTSTRAP,
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password'],
        auto_offset_reset='earliest',
        enable_auto_commit=True,
        group_id=GROUP_ID,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        request_timeout_ms=30000,
        session_timeout_ms=15000,
        metadata_max_age_ms=120000
    )

def make_producer():

    last_err = None
    for attempt in range(1, 6):
        try:
            p = KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                security_protocol=kafka_config['security_protocol'],
                sasl_mechanism=kafka_config['sasl_mechanism'],
                sasl_plain_username=kafka_config['username'],
                sasl_plain_password=kafka_config['password'],
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda v: str(v).encode("utf-8"),
                request_timeout_ms=30000,
                metadata_max_age_ms=120000,
                retries=5,
                max_in_flight_requests_per_connection=1
            )
            return p
        except Exception as e:
            last_err = e
            print(f"⚠️  Producer connect attempt {attempt}/5 failed: {e}")
            time.sleep(2 + attempt)
    raise last_err

print(f"✅ Processor starting. bootstrap={BOOTSTRAP}")

# 1) Спершу консюмер (перевіряє доступність брокера і топіка)
consumer = make_consumer()
print(f"   Consumer connected to {SENSORS_TOPIC} (group {GROUP_ID})")

# 2) Потім producer з ретраями
producer = make_producer()
print("   Producer connected.")

def send_alert(topic, data, text):
    out = {
        "sensor_id":   data["sensor_id"],
        "timestamp":   data["timestamp"],
        "temperature": data["temperature"],
        "humidity":    data["humidity"],
        "alert_message": text,
        "source_topic":  SENSORS_TOPIC,
    }
    producer.send(topic, key=data["sensor_id"], value=out)
    producer.flush()
    print(f" -> alert → {topic}: {out}")

try:
    for msg in consumer:
        d = msg.value
        t = float(d.get("temperature", 0))
        h = float(d.get("humidity", 0))

        if t > MAX_TEMP:
            send_alert(TEMP_TOPIC, d, f"Температура перевищує поріг ({t} > {MAX_TEMP})")
        if h > MAX_HUM or h < MIN_HUM:
            send_alert(HUM_TOPIC, d, f"Вологість поза межами [{MIN_HUM}; {MAX_HUM}] → {h}")
except KeyboardInterrupt:
    pass
finally:
    try:
        consumer.close()
    finally:
        producer.close()
    print("Processor closed.")
