import asyncio
import json
import random
import uuid
import os
from datetime import datetime
from aiokafka import AIOKafkaProducer
from faker import Faker

# Setup
fake = Faker()
KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')

# Topics for different data streams
TOPIC_ORDERS = 'supply-chain.orders'
TOPIC_SENSORS = 'supply-chain.iot-sensors'

async def generate_order():
    """Simulates an Order Management System (ERP/POS)"""
    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "ORDER_CREATED",
        "timestamp": datetime.utcnow().isoformat(),
        "store_id": random.randint(1, 50),
        "sku": f"SKU-{random.randint(1000, 9999)}",
        "quantity": random.choices([1, 5, 10, 50], weights=[70, 20, 9, 1])[0], # Weighted random
        "destination": {
            "address": fake.address(),
            "city": fake.city(),
            "country": "US"
        }
    }

async def generate_sensor_reading():
    """Simulates IoT devices on shipping containers"""
    return {
        "sensor_id": f"SNS-{random.randint(100, 199)}",
        "timestamp": datetime.utcnow().isoformat(),
        "type": "logistics_tracker",
        "metrics": {
            "temperature_c": round(random.uniform(-5, 30), 2), # Temp range
            "vibration_level": round(random.uniform(0, 10), 2),
            "gps": {
                "lat": float(fake.latitude()),
                "lon": float(fake.longitude())
            }
        }
    }

async def produce_data():
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS)
    # Retry connection logic
    while True:
        try:
            await producer.start()
            break
        except Exception as e:
            print(f"Failed to connect to Kafka ({KAFKA_BOOTSTRAP_SERVERS}): {e}")
            print("Retrying in 5 seconds...")
            await asyncio.sleep(5)
    
    print("🚀 Starting Mock Data Stream...")
    try:
        while True:
            # 1. Generate Data
            order = await generate_order()
            sensor = await generate_sensor_reading()

            # 2. Serialize to JSON
            order_json = json.dumps(order).encode('utf-8')
            sensor_json = json.dumps(sensor).encode('utf-8')

            # 3. Send to Kafka (Simulate different frequencies)
            # Orders come in every 0.1 to 2 seconds
            if random.random() > 0.5:
                await producer.send_and_wait(TOPIC_ORDERS, order_json)
                print(f"📦 Sent Order: {order['sku']}")
            
            # Sensor readings are more frequent
            await producer.send_and_wait(TOPIC_SENSORS, sensor_json)
            print(f"📡 Sent Sensor Data: {sensor['sensor_id']}")

            # Random sleep to simulate variable load
            await asyncio.sleep(random.uniform(0.1, 1.0))
            
    finally:
        await producer.stop()

if __name__ == "__main__":
    asyncio.run(produce_data())

