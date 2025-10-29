import json
import uuid

from confluent_kafka import Producer

producer_config = {
    "bootstrap.servers": "localhost:9092"
}

producer = Producer(producer_config)

def deliver_report(err, msg):
    if err:
        print(f"❌ Delivery failed {err}")
    else:
        print(f"✅ Delivered successful {msg.value().decode('utf-8')}")
        print(f"✅ Delivered to {msg.topic()} topic : partition {msg.partition()} : offset: {msg.offset()}")

order = {
    "order_id": str(uuid.uuid4()),
    "user": "Dhannun",
    "item": "Carrot",
    "quantity": 30,
}

value = json.dumps(order).encode("utf-8") # encode the value to hex format which the Kafka understands

# if the topic does not exist, create it and add the value in it
producer.produce(
    topic="orders",
    value=value,
    callback=deliver_report
)

producer.flush() # Very important, this makes sure the buffered events are all sent to the broker before exiting the system for any reason







