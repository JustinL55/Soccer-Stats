from pathlib import Path
import subprocess
import sys

import build_historical
import fetch_kalshi
import validate_dataset

ROOT = Path(__file__).resolve().parents[1]


def _run_help(script):
    result = subprocess.run(
        [sys.executable, str(ROOT / script), "--help"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr
    assert "usage:" in result.stdout.lower()
    return result.stdout


def test_build_historical_help():
    stdout = _run_help("scripts/build_historical.py")
    assert "--stages" in stdout
    assert "--poly-months" in stdout
    assert "--workers" in stdout


def test_fetch_kalshi_help():
    stdout = _run_help("scripts/fetch_kalshi.py")
    assert "--matches" in stdout
    assert "--out" in stdout
    assert "--competitions" in stdout


def test_validate_dataset_help():
    stdout = _run_help("scripts/validate_dataset.py")
    assert "--dataset-dir" in stdout


def test_v0_2_and_live_capture_help():
    v0_2 = _run_help("v0_2/run_all.py")
    assert "--refresh" in v0_2
    assert "--root" in v0_2
    fetch = _run_help("v0_2/fetch_espn.py")
    assert "--cache" in fetch
    recorder = _run_help("live_capture/recorder.py")
    assert "--leagues" in recorder
    assert "--out" in recorder


def test_build_historical_argument_parsing():
    args = build_historical.parse_args(
        ["--stages", "build,validate", "--poly-months", "2026-12", "--workers", "2"]
    )
    assert args.stages == "build,validate"
    assert args.poly_months == "2026-12"
    assert args.workers == 2
    assert args.refresh_discovery is False

    defaults = build_historical.parse_args([])
    assert "discover" in defaults.stages
    assert "validate" in defaults.stages
    assert defaults.workers == 4


def test_fetch_kalshi_argument_parsing():
    args = fetch_kalshi.parse_args(
        [
            "--matches",
            "dataset_v0_1/public/matches.parquet",
            "--out",
            "dataset_v0_1/local_kalshi/",
            "--months",
            "2026-12",
            "--competitions",
            "epl,ucl",
            "--limit",
            "5",
            "--workers",
            "2",
        ]
    )
    assert args.matches.endswith("matches.parquet")
    assert args.out.endswith("local_kalshi/")
    assert args.months == "2026-12"
    assert args.competitions == "epl,ucl"
    assert args.limit == 5
    assert args.workers == 2


def test_fetch_kalshi_requires_matches_and_out():
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts/fetch_kalshi.py")],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0
    combined = result.stderr + result.stdout
    assert "--matches" in combined
    assert "--out" in combined


def test_validate_dataset_argument_parsing():
    args = validate_dataset.parse_args(["--dataset-dir", "dataset_v0_1"])
    assert args.dataset_dir == "dataset_v0_1"
    defaults = validate_dataset.parse_args([])
    assert Path(defaults.dataset_dir).name == "dataset_v0_1"
