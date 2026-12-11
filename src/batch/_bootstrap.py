"""Make ``src.*`` importable when a batch script is run as a file
(``python src/batch/x.py`` locally or a spark_python_task on Databricks)."""

import sys
from pathlib import Path

try:
    PROJECT_DIR = Path(__file__).resolve().parents[2]
except NameError:
    PROJECT_DIR = Path.cwd()
if str(PROJECT_DIR) not in sys.path:
    sys.path.insert(0, str(PROJECT_DIR))
