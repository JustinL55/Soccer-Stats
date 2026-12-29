#!/usr/bin/env python3
import argparse, subprocess, sys
from pathlib import Path

HERE = Path(__file__).resolve().parent
if str(HERE) not in sys.path:
    sys.path.insert(0, str(HERE))
from paths import ROOT

def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Run the v0.2 ESPN enrichment pipeline.")
    p.add_argument("--refresh", action="store_true", help="Redownload all ESPN summaries")
    p.add_argument("--root", default=str(ROOT), help="repository root (default: parent of v0_2/)")
    p.add_argument("--matches", default=None, help="matches.parquet (default: <root>/dataset_v0_1/public/matches.parquet)")
    p.add_argument("--cache", default=None, help="ESPN summary cache directory (default: <root>/v0_2/espn_cache)")
    p.add_argument("--src", default=None, help="v0.1 dataset directory (default: <root>/dataset_v0_1)")
    p.add_argument("--out", default=None, help="v0.2 output directory (default: <root>/dataset_v0_2)")
    return p.parse_args(argv)

def main(argv=None):
    args = parse_args(argv)
    here = Path(__file__).resolve().parent
    shared = ["--root", args.root]
    fetch_args = list(shared)
    stats_args = list(shared)
    timeline_args = list(shared)
    validate_args = list(shared)
    if args.matches:
        fetch_args += ["--matches", args.matches]
        stats_args += ["--matches", args.matches]
    if args.cache:
        fetch_args += ["--cache", args.cache]
        stats_args += ["--cache", args.cache]
    if args.src:
        timeline_args += ["--src", args.src]
        validate_args += ["--v1", args.src]
    if args.out:
        stats_args += ["--out", args.out]
        timeline_args += ["--out", args.out]
        validate_args += ["--v2", args.out]
    steps = [
        ("fetch_espn.py", fetch_args + (["--refresh"] if args.refresh else [])),
        ("build_stats.py", stats_args),
        ("build_timelines.py", timeline_args),
        ("validate_v0_2.py", validate_args),
    ]
    for name, extra in steps:
        cmd = [sys.executable, str(here / name), *extra]
        print("Running", " ".join(cmd), flush=True)
        subprocess.run(cmd, check=True)

if __name__ == "__main__":
    main()
