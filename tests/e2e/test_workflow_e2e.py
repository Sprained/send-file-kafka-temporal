import pytest
import json

from unittest.mock import AsyncMock, patch, Mock
from temporalio.testing import WorkflowEnvironment
from temporalio.client import WorkflowFailureError
from temporalio.worker import Worker

from workflow import SendFileToKafka
from activities.read_file import read_json, send_kafka

class TestSendFileToKafkaE2E:
    """
    Testes E2E do workflow SendFileToKafka

    Mocks das entradas e saidas de dados externos
    Usar o temporal em memoria
    """

    @pytest.mark.asyncio
    async def test_workflow_e2e_success(self):
        """
        Testa o fluxo completo de sucesso:
        1. Workflow inicia
        2. Activity read_json lê arquivo (mockado)
        3. Activity send_kafka envia para Kafka (mockado)
        4. Workflow completa com sucesso
        """
        file_path = "/fake/path/data.json"
        mock_data = {"nome": "Teste", "date": "2025-11-18"}
        mock_file_content = json.dumps(mock_data)
        
        # Mock do arquivo
        mock_file = AsyncMock()
        mock_file.read = AsyncMock(return_value=mock_file_content)
        mock_file.__aenter__ = AsyncMock(return_value=mock_file)
        mock_file.__aexit__ = AsyncMock(return_value=None)
        
        # Mock do KafkaProducer
        mock_producer = Mock()
        mock_future = Mock()
        mock_future.get = Mock(return_value=None)
        mock_producer.send = Mock(return_value=mock_future)
        mock_producer.flush = Mock()
        mock_producer.close = Mock()
        
        with patch('aiofiles.open', return_value=mock_file):
            with patch('activities.read_file.KafkaProducer', return_value=mock_producer):
                async with await WorkflowEnvironment.start_time_skipping() as env:
                    async with Worker(
                        env.client,
                        task_queue="e2e-test-queue",
                        workflows=[SendFileToKafka],
                        activities=[read_json, send_kafka],
                    ):
                        result = await env.client.execute_workflow(
                            SendFileToKafka.run,
                            file_path,
                            id="test-e2e-workflow-success",
                            task_queue="e2e-test-queue",
                        )
        
        # 1. Verifica que o arquivo foi "lido"
        mock_file.read.assert_called_once()
        # 2. Verifica que enviou pro Kafka com os dados corretos
        mock_producer.send.assert_called_once_with("teste", value=mock_data)
        # 3. Verifica que fez flush e close
        mock_producer.flush.assert_called_once()
        mock_producer.close.assert_called_once()
        # 4. Workflow completou sem erro
        assert result is None

    @pytest.mark.asyncio
    async def test_workflow_e2e_file_not_found(self):
        """
        Testa fluxo quando arquivo não existe:
        1. Workflow inicia
        2. Activity read_json falha (FileNotFoundError)
        3. Temporal faz retry (3 tentativas)
        4. Workflow falha após esgotarem as tentativas
        """
        file_path = "/fake/path/nonexistent.json"

        mock_open_call = Mock(side_effect=FileNotFoundError("Arquivo não existe"))
        
        # Mock que sempre falha
        with patch('aiofiles.open', mock_open_call):
            async with await WorkflowEnvironment.start_time_skipping() as env:
                async with Worker(
                    env.client,
                    task_queue="e2e-test-queue",
                    workflows=[SendFileToKafka],
                    activities=[read_json, send_kafka],
                ):
                    # Espera que falhe após 3 tentativas (retry_policy)
                    with pytest.raises(Exception) as exc_info:
                        await env.client.execute_workflow(
                            SendFileToKafka.run,
                            file_path,
                            id="test-e2e-workflow-file-not-found",
                            task_queue="e2e-test-queue",
                        )
                    
                    # TODO: Caso não tenha um try except para retorno das mensagens não consegue pegar o erro por conta do jeito que o temporal encapsula
                    assert exc_info.value is not None
                    # Validar se o retorno foi de um erro
                    assert isinstance(exc_info.value, WorkflowFailureError)
                    # Validar se realmente tentou as 3 tentativas do retry
                    assert mock_open_call.call_count == 3
