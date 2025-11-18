import pytest
import json

from unittest.mock import Mock, patch, MagicMock

from activities.read_file import send_kafka


class TestSendKafkaActivity:
    """Testes unitarios para activity send_kafka para seguir como modelo"""

    @pytest.mark.asyncio
    async def test_send_kafka_success(self):
        """
        Testa se send_kafka envia dados com sucesso para o Kafka
        """

        mock_data = {"nome": "Teste", "date": "2025-11-18"}
        topic = "teste"

        # Cria mocks para o KafkaProducer
        mock_producer = Mock()
        mock_future = Mock()
        mock_future.get = Mock(return_value=None)  # Simula envio bem-sucedido
        mock_producer.send = Mock(return_value=mock_future)
        mock_producer.flush = Mock()
        mock_producer.close = Mock()

        # Intercepta o KafkaProducer e mocka ele
        with patch("activities.read_file.KafkaProducer", return_value=mock_producer):
            await send_kafka(mock_data, topic)

        mock_producer.send.assert_called_once_with(topic, value=mock_data)
        mock_producer.flush.assert_called_once()
        mock_producer.close.assert_called_once()
