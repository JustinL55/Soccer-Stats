from pathlib import Path
import importlib
import py_compile
import sys

ROOT = Path(__file__).resolve().parents[1]


def test_core_modules_import():
    for name in ("sm_http", "common", "build_historical", "fetch_kalshi", "validate_dataset"):
        module = importlib.import_module(name)
        assert module is not None


def test_repo_root_is_not_hardcoded_workspace_path():
    import common
    import sm_http
    import validate_dataset

    assert sm_http.ROOT == ROOT
    assert common.ROOT == ROOT
    assert validate_dataset.ROOT == ROOT
    assert sm_http.CACHE == ROOT / "cache"


def test_pipeline_scripts_compile():
    for rel in (
        "pipeline/fetch_espn_summaries.py",
        "pipeline/match_probe.py",
        "pipeline/match_probe_2025.py",
        "scripts/build_historical.py",
        "scripts/fetch_kalshi.py",
        "scripts/validate_dataset.py",
        "scripts/sm_http.py",
        "scripts/common.py",
        "v0_2/run_all.py",
        "v0_2/fetch_espn.py",
        "v0_2/build_stats.py",
        "v0_2/build_timelines.py",
        "v0_2/validate_v0_2.py",
        "v0_2/paths.py",
        "live_capture/recorder.py",
        "live_capture/lc_common.py",
        "live_capture/discovery.py",
        "live_capture/books.py",
        "live_capture/espn_live.py",
        "live_capture/writer.py",
        "live_capture/upload_hf.py",
        "live_capture/ci_live_smoke.py",
        "live_capture/tests/test_daemon_drain.py",
    ):
        py_compile.compile(str(ROOT / rel), doraise=True)


def test_python_dependencies_import():
    for name in ("numpy", "pandas", "pyarrow", "requests", "websockets", "duckdb", "huggingface_hub"):
        assert importlib.import_module(name) is not None
