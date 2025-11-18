import pytest
import json

from unittest.mock import AsyncMock, patch
from activities.read_file import read_json

# TODO: rodar todos os testes do arquivo: uv run pytest tests/unit/activities/test_read_json_activity.py -v
# TODO: rodar somente a classe especifica: uv run pytest tests/unit/activities/test_read_json_activity.py::TestReadJsonActivity -v
# TODO: rodar teste especifico: uv run pytest tests/unit/activities/test_read_json_activity.py::TestReadJsonActivity::test_read_json_success -v

class TestReadJsonActivity:
    """Testes unitarios para activity read_json para seguir como modelo"""

    # Usar o @pytest.mark.asyncio para poder rodar funções assincronas
    @pytest.mark.asyncio
    async def test_read_json_success(self):
        # Criação dos dados para mocks
        mock_data = {"nome": "Teste", "date": "2025-11-18"}
        mock_file_content = json.dumps(mock_data)

        # Criação de um mock assincrono para o aiofiles.open
        mock_file = AsyncMock()
        mock_file.read = AsyncMock(return_value=mock_file_content)
        mock_file.__aenter__ = AsyncMock(return_value=mock_file)
        mock_file.__aexit__ = AsyncMock(return_value=None)

        # Mock do aiofiles.open para não ler arquivos
        with patch("aiofiles.open", return_value=mock_file):
            result = await read_json("fake_path.json")

        assert result == mock_data
        assert isinstance(result, dict)
        assert result["nome"] == "Teste"

    @pytest.mark.asyncio
    async def test_read_json_file_not_found(self):
        """
        Testa se read_json lança erro quando arquivo não existe
        """

        # Mock para o aiofiles.open lançar erro FileNotFoundError
        with patch("aiofiles.open", side_effect=FileNotFoundError):
            with pytest.raises(FileNotFoundError):
                await read_json("arquivo_inexistente.json")

    @pytest.mark.asyncio
    async def test_read_json_invalid_json(self):
        """
        Testa se read_json lança erro quando JSON é inválido
        """
        invalid_json = "{ json invalido }"

        mock_file = AsyncMock()
        mock_file.read = AsyncMock(return_value=invalid_json)
        mock_file.__aenter__ = AsyncMock(return_value=mock_file)
        mock_file.__aexit__ = AsyncMock(return_value=None)

        with patch("aiofiles.open", return_value=mock_file):
            with pytest.raises(json.JSONDecodeError):
                await read_json("invalid.json")
