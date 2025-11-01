from temporalio import activity
from kafka import KafkaProducer
import aiofiles
import json

@activity.defn
async def read_json(file_path: str):
    print(f"Read file: {file_path}")

    async with aiofiles.open(file_path, mode="r") as f:
        data = await f.read()
        data = json.loads(data)
    
    print("Success read file")
    return data

@activity.defn
async def send_kafka(data: dict, topic: str = "teste"):
    print("Start data sender")

    producer = KafkaProducer(
        bootstrap_servers=['localhost:9092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')  
    )
    future = producer.send(topic, value=data)
    future.get(timeout=10)

    producer.flush()
    producer.close()

    print("Finish data sender")