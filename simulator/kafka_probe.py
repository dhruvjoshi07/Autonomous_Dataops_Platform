import os

from kafka import KafkaProducer


brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "host.docker.internal:19092")
producer = KafkaProducer(
    bootstrap_servers=brokers,
    request_timeout_ms=5000,
)
print(f"Kafka bootstrap connected: {producer.bootstrap_connected()}")
producer.close()
