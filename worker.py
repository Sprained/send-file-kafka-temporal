from temporalio.client import Client
from temporalio.worker import Worker
import asyncio

from activities.read_file import read_json, send_kafka
from workflow import SendFileToKafka

async def main():
    print("Start worker")

    client = await Client.connect("localhost:7233")

    print("Client connect")

    worker = Worker(
        client,
        task_queue="send-file-kafka",
        workflows=[SendFileToKafka],
        activities=[read_json, send_kafka]
    )

    await worker.run()

if __name__ == "__main__":
    asyncio.run(main())