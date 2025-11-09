from kafka.admin import KafkaAdminClient, NewTopic
from configs import kafka_config
import time
import sys

MY_ID = "oleksiy"
TOPICS = {
    f"building_sensors_{MY_ID}": 2,
    f"temperature_alerts_{MY_ID}": 1,
    f"humidity_alerts_{MY_ID}": 1,
}
REPLICATION_FACTOR = 1
CLIENT_ID = f"admin_{MY_ID}"

def make_admin():
    return KafkaAdminClient(
        bootstrap_servers=kafka_config['bootstrap_servers'],
        security_protocol=kafka_config['security_protocol'],
        sasl_mechanism=kafka_config['sasl_mechanism'],
        sasl_plain_username=kafka_config['username'],
        sasl_plain_password=kafka_config['password'],
        client_id=CLIENT_ID
    )

try:
    admin = make_admin()
except Exception as e:
    print(f"❌ NoBrokersAvailable / auth error: {e}")
    sys.exit(1)

new_topics = [
    NewTopic(name=name, num_partitions=parts, replication_factor=REPLICATION_FACTOR)
    for name, parts in TOPICS.items()
]

try:
    admin.create_topics(new_topics=new_topics, validate_only=False)
    print("✅ Topics created.")
except Exception as e:
    if "TopicAlreadyExistsError" in str(e):
        print("⚠️ Topics already exist. Continue.")
    else:
        print(f"❌ Error creating topics: {e}")

time.sleep(1)

print("\n--- Список топіків із вашим ID ---")
all_topics = admin.list_topics()

names = list(all_topics.keys()) if hasattr(all_topics, "keys") else list(all_topics)
for t in sorted(n for n in names if MY_ID in n):
    print(t)

admin.close()
