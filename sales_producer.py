from confluent_kafka import Producer
import json
import time
import random
import uuid

# Kafka configuration (update with your own credentials)
conf = {
    'bootstrap.servers': 'pkc-921jm.us-east-2.aws.confluent.cloud:9092',
    'security.protocol': 'SASL_SSL',
    'sasl.mechanism': 'PLAIN',
    'sasl.username': 'LQDOQU5I6GBZW3QZ',
    'sasl.password': 'cfltXnxrKP9My4a2IZr5r9u8UJoY/o9Yip3mHTuhsGmJwBus8QFnF5z1tHsbCBaQ'
}

producer = Producer(conf)

products = [
    {"name": "Shoes", "category": "Apparel"},
    {"name": "Laptop", "category": "Electronics"},
    {"name": "Coffee Maker", "category": "Home Appliances"},
    {"name": "Smartphone", "category": "Electronics"},
    {"name": "Backpack", "category": "Accessories"}
]

regions = ["North", "South", "East", "West"]

print("🚀 Starting data stream... Press Ctrl+C to stop.")

while True:
    product = random.choice(products)
    transaction = {
        "transaction_id": str(uuid.uuid4()),
        "product": product["name"],
        "category": product["category"],
        "price": round(random.uniform(20, 500), 2),
        "quantity": random.randint(1, 5),
        "region": random.choice(regions),
        "timestamp": int(time.time())
    }
    producer.produce("sales_topic", json.dumps(transaction).encode('utf-8'))
    producer.flush()
    print("Sent:", transaction)
    time.sleep(1)

