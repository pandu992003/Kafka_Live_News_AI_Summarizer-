# # consumer.py
# from kafka import KafkaConsumer #
# import json

# BOOTSTRAP = "localhost:29092"
# TOPIC = "events"

# consumer = KafkaConsumer(
#     TOPIC,
#     bootstrap_servers=BOOTSTRAP,
#     auto_offset_reset='earliest',        # read from beginning if no offsets stored
#     enable_auto_commit=True,
#     group_id='test-consumer-group',
#     value_deserializer=lambda m: json.loads(m.decode("utf-8"))
# )

# print(f"Listening to topic '{TOPIC}' on {BOOTSTRAP} ...")

# try:
#     for msg in consumer:
#         print("PART", msg.partition,
#               "OFFSET", msg.offset,
#               "VALUE:", msg.value)
# except KeyboardInterrupt:
#     print("Stopping consumer...")
# finally:
#     consumer.close()



# consumer.py
from kafka import KafkaConsumer
import json
import os

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "rss.raw")
GROUP_ID = os.getenv("KAFKA_CONSUMER_GROUP", "rss-python-consumer-1")

consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers=BOOTSTRAP,
    auto_offset_reset='earliest',     # if no offsets, read from beginning
    enable_auto_commit=True,
    group_id=GROUP_ID,
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

print(f"Listening to topic '{TOPIC}' on {BOOTSTRAP} as group '{GROUP_ID}' ...")

try:
    for msg in consumer:
        print("PART", msg.partition, "OFFSET", msg.offset)
        print("VALUE:", json.dumps(msg.value, indent=2, ensure_ascii=False))
except KeyboardInterrupt:
    print("Stopping consumer...")
finally:
    consumer.close()
