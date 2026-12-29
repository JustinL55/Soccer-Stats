from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
SCRIPTS = ROOT / "scripts"
V0_2 = ROOT / "v0_2"
LIVE_CAPTURE = ROOT / "live_capture"
for path in (SCRIPTS, V0_2, LIVE_CAPTURE):
    if str(path) not in sys.path:
        sys.path.insert(0, str(path))
