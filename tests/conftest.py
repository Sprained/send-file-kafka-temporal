import sys
from pathlib import Path

# TODO: Caso teste não reconheça os imports das actitivies

# Adiciona a raiz do projeto no PYTHONPATH
project_root = Path(__file__).parent.parent
sys.path.insert(0, str(project_root))

# Solução com proprio uv
# uv pip install -e .