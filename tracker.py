from confluent_kafka import Consumer
import json

consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order-tracker',
    'auto.offset.reset': 'earliest'
})

consumer.subscribe(['orders'])

print("Listening for messages on 'orders' topic...")

while True:
    msg = consumer.poll(1.0)  # Poll for messages with a timeout of 1 second

    if msg is None:
        continue  # No message received, continue polling
    if msg.error():
        print(f"Consumer error: {msg.error()}")
        continue

    order = json.loads(msg.value().decode('utf-8'))
    print(f"Received order: {order}")