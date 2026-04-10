from pathlib import Path
import sys


# Ensure local src-layout package is importable when running from repo root.
ROOT = Path(__file__).resolve().parent
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from time_series_app.main import app
