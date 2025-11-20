from kafka import KafkaConsumer
import json
from config import *

def main():
    consumer = KafkaConsumer(
    RESULT_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    auto_offset_reset='earliest',
    group_id='test-consumer-1',
    enable_auto_commit=True,
    value_deserializer=lambda v: json.loads(v.decode('utf-8')),
)

    print(f"Listening on topic: {RESULT_TOPIC}")
    print("Press Ctrl + C to stop\n")
    try:
        for msg in consumer:
            print("----- EVENT -----")
            print("Partition:", msg.partition)
            print("Offset:", msg.offset)
            print("Key:", msg.key)
            print("Value:", msg.value)
            print()
    except KeyboardInterrupt:
        print("Stopped consumer.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
