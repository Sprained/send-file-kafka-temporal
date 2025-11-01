from temporalio.client import Client
import asyncio

from workflow import SendFileToKafka

async def main():
    client = await Client.connect("localhost:7233")

    result = await client.execute_workflow(
        SendFileToKafka,
        "data.json",
        id="001",
        task_queue="send-file-kafka"
    )

    print(result)

if __name__ == "__main__":
    asyncio.run(main())