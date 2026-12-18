
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers="127.0.0.1:9092",
    key_serializer=lambda key: key.encode("utf-8"),
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    acks="all"
)

event = {
    "event_id": 2,
    "region": "GZ",
    "quad_class": 4,
    "goldstein": -7.0,
    "source_domain": "example.com"
}

result = producer.send(
    topic="escalalert-test",
    key=event["region"],
    value=event
).get(timeout=30)

print("Message sent successfully")
print("Topic:", result.topic)
print("Partition:", result.partition)
print("Offset:", result.offset)

producer.close()
