from pathlib import Path
import sys

import fetch_espn
import paths
import run_all
import validate_v0_2

ROOT = Path(__file__).resolve().parents[1]


def test_v0_2_paths_default_to_repo_root():
    assert paths.ROOT == ROOT
    assert paths.HERE == ROOT / "v0_2"
    assert paths.DEFAULT_CACHE == ROOT / "v0_2" / "espn_cache"
    assert paths.DEFAULT_V1 == ROOT / "dataset_v0_1"
    assert paths.DEFAULT_V2 == ROOT / "dataset_v0_2"
    assert fetch_espn.ROOT == ROOT
    assert fetch_espn.CACHE == ROOT / "v0_2" / "espn_cache"
    assert validate_v0_2.ROOT == ROOT
    source = (ROOT / "v0_2" / "fetch_espn.py").read_text()
    source += (ROOT / "v0_2" / "build_timelines.py").read_text()
    source += (ROOT / "v0_2" / "validate_v0_2.py").read_text()
    assert "/workspace/sport-markets" not in source


def test_v0_2_cli_defaults_and_overrides():
    fetch_defaults = fetch_espn.parse_args([])
    assert Path(fetch_defaults.root) == ROOT
    assert fetch_defaults.matches is None
    assert fetch_defaults.cache is None
    assert fetch_defaults.refresh is False

    run_args = run_all.parse_args(
        ["--refresh", "--root", str(ROOT), "--cache", "v0_2/espn_cache", "--out", "dataset_v0_2"]
    )
    assert run_args.refresh is True
    assert run_args.cache == "v0_2/espn_cache"
    assert run_args.out == "dataset_v0_2"

    validate_args = validate_v0_2.parse_args(["--v1", "dataset_v0_1", "--v2", "dataset_v0_2"])
    assert validate_args.v1 == "dataset_v0_1"
    assert validate_args.v2 == "dataset_v0_2"


def test_live_capture_root_is_repo_relative():
    live_root = ROOT / "live_capture"
    if str(live_root) not in sys.path:
        sys.path.insert(0, str(live_root))
    import lc_common
    import recorder

    assert lc_common.ROOT == ROOT
    assert lc_common.DEFAULT_OUT == live_root / "data"
    args = recorder.build_parser().parse_args(["list"])
    assert Path(args.out) == live_root / "data"
    enabled = {"epl", "laliga", "seriea", "bundesliga", "ligue1", "ucl", "europa"}
    registry = __import__("discovery").load_registry()
    assert enabled <= {k for k, v in registry.items() if v.get("enabled")}
