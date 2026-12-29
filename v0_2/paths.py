"""Repo-relative defaults for the v0.2 enrichment pipeline."""
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
DEFAULT_CACHE = HERE / "espn_cache"
DEFAULT_V1 = ROOT / "dataset_v0_1"
DEFAULT_V2 = ROOT / "dataset_v0_2"
DEFAULT_MATCHES = DEFAULT_V1 / "public" / "matches.parquet"
