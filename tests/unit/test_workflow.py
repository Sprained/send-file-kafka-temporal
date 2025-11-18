import pytest

from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker
from temporalio import activity

from workflow import SendFileToKafka


class TestSendFileToKafkaWorkflow:
    """Testes unitários para o workflow SendFileToKafka para usar como modelo"""

    @pytest.mark.asyncio
    async def test_workflow_success(self):
        """
        Testa o fluxo completo de sucesso do workflow
        """

        file_path = "/fake/path/data.json"
        mock_data = {"nome": "Teste", "date": "2025-11-18"}

        # Cria mocks para as activities
        @activity.defn(name="read_json")
        async def mock_read_json(path: str):
            return mock_data

        @activity.defn(name="send_kafka")
        async def mock_send_kafka(data: dict):
            pass

        # Cria um ambiente de teste para ser usado, sem precisar instanciar o temporal para rodar
        async with await WorkflowEnvironment.start_time_skipping() as env:
            # Registra o worker com as activities mockadas
            async with Worker(
                env.client,
                task_queue="test-queue",
                workflows=[SendFileToKafka],
                activities=[mock_read_json, mock_send_kafka],
            ):
                result = await env.client.execute_workflow(
                    SendFileToKafka.run,
                    file_path,
                    id="test-workflow-success",
                    task_queue="test-queue",
                )

                assert result is None

    @pytest.mark.asyncio
    async def test_workflow_read_json_failure(self):
        """
        Testa comportamento quando read_json falha
        """

        file_path = "/fake/path/nonexistent.json"

        @activity.defn(name="read_json")
        async def mock_read_json_fail(path: str):
            raise FileNotFoundError(f"Arquivo não encontrado: {path}")

        @activity.defn(name="send_kafka")
        async def mock_send_kafka(data: dict):
            pass

        async with await WorkflowEnvironment.start_time_skipping() as env:
            async with Worker(
                env.client,
                task_queue="test-queue",
                workflows=[SendFileToKafka],
                activities=[mock_read_json_fail, mock_send_kafka],
            ):
                # Espera que o workflow falhe após as tentativas de retry
                with pytest.raises(Exception):
                    await env.client.execute_workflow(
                        SendFileToKafka.run,
                        file_path,
                        id="test-workflow-read-fail",
                        task_queue="test-queue",
                    )
