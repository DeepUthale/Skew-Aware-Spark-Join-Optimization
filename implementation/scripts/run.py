"""Launch a module with the project-local Java runtime and Python interpreter."""
import os
from pathlib import Path
import subprocess
import sys

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root))
from skewjoin.runtime import configure_environment

configure_environment()
os.environ['PYTHONPATH'] = str(root) + os.pathsep + os.environ.get('PYTHONPATH', '')
if len(sys.argv) < 2:
    raise SystemExit('Usage: .venv/bin/python scripts/run.py MODULE [arguments]')
raise SystemExit(subprocess.call([sys.executable, '-m', *sys.argv[1:]], cwd=root))
