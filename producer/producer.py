from kafka import KafkaProducer
import json
import time

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all",
    retries=3
)

file_path = "../data/input/orders.jsonl"

print("🚀 Streaming orders to Kafka...\n")

try:
    with open(file_path, "r") as file:
        for line in file:
            line = line.strip()

            if not line:
                continue

            order = json.loads(line)

            # Send message
            future = producer.send("orders", value=order)

            try:
                # Wait until broker acknowledges the message
                metadata = future.get(timeout=10)

                print(
                    f"✅ Sent Successfully\n"
                    f"Topic     : {metadata.topic}\n"
                    f"Partition : {metadata.partition}\n"
                    f"Offset    : {metadata.offset}\n"
                    f"Data      : {order}\n"
                )

            except Exception as e:
                print("❌ Failed to send message")
                print(e)

            time.sleep(1)

except FileNotFoundError:
    print(f"❌ File not found: {file_path}")

except json.JSONDecodeError as e:
    print("❌ Invalid JSON:", e)

finally:
    producer.flush()
    producer.close()
    print("Producer Closed")