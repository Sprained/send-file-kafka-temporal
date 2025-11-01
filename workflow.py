from temporalio.common import RetryPolicy
from temporalio import workflow
from datetime import timedelta

@workflow.defn
class SendFileToKafka:

    @workflow.run
    async def run(self, file_path: str) -> dict:
        print("Start workflow")

        data = await workflow.execute_activity(
            "read_json",
            file_path,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(
                maximum_attempts=3,
                initial_interval=timedelta(seconds=1),
                maximum_interval=timedelta(seconds=10),
            ),
        )

        await workflow.execute_activity(
            "send_kafka",
            data,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=RetryPolicy(
                maximum_attempts=3,
                initial_interval=timedelta(seconds=1),
                maximum_interval=timedelta(seconds=10),
            ),
        )

        print(data)
