import json

from confluent_kafka import Consumer

consumer_config = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "order-tracker", # For multiple instances, the replicas will have same group ID for event distribution
    "auto.offset.reset": "earliest", # this simply means process in FIFO manner
}

consumer = Consumer(consumer_config)

consumer.subscribe(["orders"]) # can subscribe to many topics, e.g consumer.subscribe(["orders", "notifications"])

print("🟢 Consumer is running and subscribed to orders")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("❌ Error: ", msg.error())

        value = msg.value().decode("utf-8")

        order = json.loads(value)

        print(f"📦 Received order: {order['quantity']} x {order['item']} from {order['user']}")
except KeyboardInterrupt:
    print("\n 🔴 Stopping consumer")
finally:
    # Crucial for properly releasing resources associated with the consumer instance
    # And ensures that network connections and file handles are closed.
    # Offset are committed and the consumer's partition assignments are revoked
    consumer.close()
