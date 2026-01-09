# kafka_client.py
import json
from kafka import KafkaConsumer, KafkaProducer
from config import KAFKA_BOOTSTRAP, INPUT_TOPIC

def make_consumer(topic=INPUT_TOPIC, group_id=None, auto_offset_reset='latest'):
    return KafkaConsumer(
        topic,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=True,
        group_id=group_id
    )

def make_producer():
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8')
    )
    