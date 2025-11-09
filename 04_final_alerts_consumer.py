from kafka import KafkaConsumer
from configs import kafka_config
import json

MY_ID = "oleksiy"
ALERT_TOPICS = [f"temperature_alerts_{MY_ID}", f"humidity_alerts_{MY_ID}"]
GROUP_ID = f"final_monitor_{MY_ID}"

consumer = KafkaConsumer(
    *ALERT_TOPICS,
    bootstrap_servers=kafka_config['bootstrap_servers'],
    security_protocol=kafka_config['security_protocol'],
    sasl_mechanism=kafka_config['sasl_mechanism'],
    sasl_plain_username=kafka_config['username'],
    sasl_plain_password=kafka_config['password'],
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    group_id=GROUP_ID,
    value_deserializer=lambda v: json.loads(v.decode("utf-8")),
)

print(f"✅ Monitor waiting on {ALERT_TOPICS}")

try:
    for m in consumer:
        a = m.value
        print("\n" + "="*60)
        print(f"🚨 ALERT from topic '{m.topic}' (partition {m.partition})")
        print(f"  sensor_id : {a.get('sensor_id')}")
        print(f"  timestamp : {a.get('timestamp')}")
        print(f"  values    : T={a.get('temperature')}°C  H={a.get('humidity')}%")
        print(f"  message   : {a.get('alert_message')}")
        print("="*60)
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    print("Monitor closed.")
