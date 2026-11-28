from confluent_kafka import Producer
import json
import uuid

prodcuder = Producer({'bootstrap.servers': 'localhost:9092'})

order = {
    "order_id": str(uuid.uuid4()),
    "user": {
        "user_id": str(uuid.uuid4()),
        "name": "John Doe",
        "email": "john.doe@example.com"
    },
    "item": "mushroom pizza",
    "quantity": 2,
}

value = json.dumps(order).encode('utf-8')

prodcuder.produce(topic='orders', value=value, callback=lambda err, msg: print(f"Message sent to {msg.topic()} [{msg.partition()}] at offset {msg.offset()}") if not err else print(f"Failed to send message: {err}"))
prodcuder.flush()