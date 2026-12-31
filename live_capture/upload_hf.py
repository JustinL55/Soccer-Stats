#!/usr/bin/env python3
"""Upload compacted Track B live-capture files to Hugging Face.

Public Polymarket + ESPN files go to JustinL55/soccer-prediction-markets under
live_capture/<league>/<match_dir>/. Kalshi order books stay off that public
dataset: they are uploaded only to HF_KALSHI_PRIVATE_REPO (default
JustinL55/soccer-prediction-markets-kalshi-private) after HfApi.repo_info
confirms private is True. The check fails closed.

Each run writes unique remote filenames so a later segment of the same match
cannot overwrite an earlier capture. Files for a repo are batched into one
create_commit.

If HF_TOKEN is missing or empty, print a message and exit 0 so dry runs and
PR smoke tests succeed without secrets.
"""
from __future__ import annotations

import argparse
import os
import re
import secrets
import sys
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

HERE = Path(__file__).resolve().parent
DEFAULT_DATA = HERE / "data"
DEFAULT_PUBLIC_REPO = "JustinL55/soccer-prediction-markets"
DEFAULT_KALSHI_REPO = "JustinL55/soccer-prediction-markets-kalshi-private"
PUBLIC_TABLES = ("polymarket_orderbook", "espn_live_stats")
KALSHI_TABLES = ("kalshi_orderbook",)


class KalshiPrivacyError(RuntimeError):
    """Raised when the Kalshi target repo is missing or not private."""


def hf_token() -> str:
    return (os.environ.get("HF_TOKEN") or "").strip()


def kalshi_private_repo() -> str:
    return (os.environ.get("HF_KALSHI_PRIVATE_REPO") or DEFAULT_KALSHI_REPO).strip() or DEFAULT_KALSHI_REPO


def _safe_run_id(value: str) -> str:
    cleaned = re.sub(r"[^A-Za-z0-9._-]+", "", value or "")[:64]
    return cleaned or "run"


def capture_run_id() -> str:
    """Prefer GITHUB_RUN_ID; otherwise a short UTC/random suffix."""
    github_id = (os.environ.get("GITHUB_RUN_ID") or "").strip()
    if github_id:
        return _safe_run_id(github_id)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{stamp}_{secrets.token_hex(3)}"


def upload_suffix(now: datetime | None = None, run_id: str | None = None) -> str:
    now = now or datetime.now(timezone.utc)
    ts = now.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    return f"{ts}_{_safe_run_id(run_id or capture_run_id())}"


def iter_match_dirs(data_root: Path) -> list[tuple[str, Path]]:
    """Return (league, match_dir) pairs under data_root/<league>/<match_dir>/."""
    found: list[tuple[str, Path]] = []
    if not data_root.is_dir():
        return found
    for league_dir in sorted(p for p in data_root.iterdir() if p.is_dir()):
        for match_dir in sorted(p for p in league_dir.iterdir() if p.is_dir()):
            if (match_dir / "manifest.json").is_file() or (match_dir / "public").is_dir() or (
                match_dir / "local_kalshi"
            ).is_dir():
                found.append((league_dir.name, match_dir))
    return found


def _compact_table(table_dir: Path, name: str) -> Path | None:
    """Write <name>.parquet from part files when the compacted file is missing."""
    out = table_dir / f"{name}.parquet"
    if out.is_file():
        return out
    parts_dir = table_dir / name
    parts = sorted(parts_dir.glob("part-*.parquet")) if parts_dir.is_dir() else []
    if not parts:
        return None
    table = pq.read_table(parts[0]) if len(parts) == 1 else pa.concat_tables([pq.read_table(p) for p in parts])
    tmp = out.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp, compression="zstd")
    tmp.replace(out)
    return out


def compact_captures(data_root: Path) -> int:
    """Ensure each recorded match has compacted public and Kalshi Parquet files."""
    compacted = 0
    for _, match_dir in iter_match_dirs(data_root):
        public = match_dir / "public"
        if public.is_dir():
            for name in PUBLIC_TABLES:
                if _compact_table(public, name) is not None:
                    compacted += 1
        kalshi = match_dir / "local_kalshi"
        if kalshi.is_dir():
            for name in KALSHI_TABLES:
                if _compact_table(kalshi, name) is not None:
                    compacted += 1
    return compacted


def _remote_name(local_name: str, suffix: str) -> str:
    path = Path(local_name)
    return f"{path.stem}_{suffix}{path.suffix}"


def public_upload_files(match_dir: Path, suffix: str) -> list[tuple[Path, str]]:
    """Local path + unique path relative to the match dir for the public dataset.

    Includes manifest.json and compacted public/*.parquet only. Never includes
    local_kalshi/, raw JSONL, or Parquet part files.
    """
    files: list[tuple[Path, str]] = []
    manifest = match_dir / "manifest.json"
    if manifest.is_file():
        files.append((manifest, _remote_name("manifest.json", suffix)))
    public = match_dir / "public"
    if public.is_dir():
        for path in sorted(public.glob("*.parquet")):
            if path.is_file():
                files.append((path, f"public/{_remote_name(path.name, suffix)}"))
    return files


def kalshi_upload_files(match_dir: Path, suffix: str) -> list[tuple[Path, str]]:
    """Local path + unique path relative to the match dir for the private Kalshi dataset."""
    files: list[tuple[Path, str]] = []
    manifest = match_dir / "manifest.json"
    if manifest.is_file():
        files.append((manifest, _remote_name("manifest.json", suffix)))
    kalshi = match_dir / "local_kalshi"
    if kalshi.is_dir():
        for path in sorted(kalshi.glob("*.parquet")):
            if path.is_file():
                files.append((path, f"local_kalshi/{_remote_name(path.name, suffix)}"))
    return files


def assert_kalshi_repo_private(api, repo_id: str, token: str) -> None:
    """Fail closed unless the Hub reports the Kalshi dataset as private=True."""
    try:
        info = api.repo_info(repo_id=repo_id, repo_type="dataset", token=token)
    except Exception as ex:
        raise KalshiPrivacyError(
            f"Refusing Kalshi upload: could not verify that {repo_id} is private ({ex!r})."
        ) from ex
    private = getattr(info, "private", None)
    if private is not True:
        raise KalshiPrivacyError(
            f"Refusing Kalshi upload: {repo_id} is not private (private={private!r}). "
            "Kalshi captures may only be uploaded to a private Hugging Face dataset."
        )


def _collect_repo_files(
    matches: list[tuple[str, Path]],
    suffix: str,
    *,
    public: bool,
) -> list[tuple[Path, str]]:
    collected: list[tuple[Path, str]] = []
    for league, match_dir in matches:
        files = public_upload_files(match_dir, suffix) if public else kalshi_upload_files(match_dir, suffix)
        prefix = f"live_capture/{league}/{match_dir.name}"
        for local, rel in files:
            if public and ("local_kalshi" in Path(rel).parts or rel.endswith(".jsonl")):
                raise RuntimeError(f"refusing to upload {rel} to the public dataset")
            collected.append((local, f"{prefix}/{rel}"))
    return collected


def _commit_files(api, repo_id: str, token: str, files: list[tuple[Path, str]], label: str) -> int:
    if not files:
        return 0
    from huggingface_hub import CommitOperationAdd

    operations = [
        CommitOperationAdd(path_in_repo=path_in_repo, path_or_fileobj=str(local))
        for local, path_in_repo in files
    ]
    api.create_commit(
        repo_id=repo_id,
        operations=operations,
        commit_message=f"Track B live capture ({label}): {len(operations)} file(s)",
        repo_type="dataset",
        token=token,
    )
    for _, path_in_repo in files:
        print(f"queued {label}: {path_in_repo} -> {repo_id}")
    print(f"committed {len(files)} {label} file(s) to {repo_id}")
    return len(files)


def upload_captures(
    data_root: Path,
    *,
    api=None,
    token: str | None = None,
    public_repo: str = DEFAULT_PUBLIC_REPO,
    kalshi_repo: str | None = None,
    compact: bool = True,
    run_suffix: str | None = None,
) -> dict:
    token = hf_token() if token is None else token.strip()
    if not token:
        print("HF_TOKEN is missing or empty; skipping Hugging Face upload.")
        return {"skipped": True, "reason": "missing_hf_token", "public_files": 0, "kalshi_files": 0}

    if api is None:
        from huggingface_hub import HfApi

        api = HfApi(token=token)

    kalshi_repo = (kalshi_repo or kalshi_private_repo()).strip()
    suffix = run_suffix or upload_suffix()
    if compact:
        n = compact_captures(data_root)
        print(f"compacted {n} table(s) under {data_root}")

    matches = iter_match_dirs(data_root)
    if not matches:
        print(f"no recorded match directories under {data_root}")
        return {"skipped": False, "public_files": 0, "kalshi_files": 0, "matches": 0, "run_suffix": suffix}

    public_files = _collect_repo_files(matches, suffix, public=True)
    public_count = _commit_files(api, public_repo, token, public_files, "public")

    kalshi_jobs = [
        (league, match_dir)
        for league, match_dir in matches
        if any(rel.startswith("local_kalshi/") for _, rel in kalshi_upload_files(match_dir, suffix))
    ]
    kalshi_count = 0
    if kalshi_jobs:
        if kalshi_repo == public_repo:
            raise KalshiPrivacyError(
                f"Refusing Kalshi upload: HF_KALSHI_PRIVATE_REPO ({kalshi_repo}) is the public dataset."
            )
        assert_kalshi_repo_private(api, kalshi_repo, token)
        print(f"verified {kalshi_repo} is private; uploading Kalshi captures")
        kalshi_files = _collect_repo_files(kalshi_jobs, suffix, public=False)
        kalshi_count = _commit_files(api, kalshi_repo, token, kalshi_files, "kalshi-private")

    print(
        f"upload complete: {len(matches)} match dir(s), "
        f"{public_count} public file(s), {kalshi_count} private Kalshi file(s), suffix={suffix}"
    )
    return {
        "skipped": False,
        "matches": len(matches),
        "public_files": public_count,
        "kalshi_files": kalshi_count,
        "public_repo": public_repo,
        "kalshi_repo": kalshi_repo,
        "run_suffix": suffix,
    }


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--data", default=str(DEFAULT_DATA), help="capture root (default live_capture/data)")
    p.add_argument("--public-repo", default=DEFAULT_PUBLIC_REPO)
    p.add_argument("--kalshi-repo", default=None, help="override HF_KALSHI_PRIVATE_REPO")
    p.add_argument("--compact-only", action="store_true", help="compact Parquet tables and exit")
    p.add_argument("--no-compact", action="store_true", help="skip compaction before upload")
    return p


def main(argv=None) -> int:
    args = build_parser().parse_args(argv)
    data_root = Path(args.data)
    if args.compact_only:
        n = compact_captures(data_root)
        print(f"compacted {n} table(s) under {data_root}")
        return 0
    try:
        result = upload_captures(
            data_root,
            public_repo=args.public_repo,
            kalshi_repo=args.kalshi_repo,
            compact=not args.no_compact,
        )
    except KalshiPrivacyError as ex:
        print(str(ex), file=sys.stderr)
        return 2
    if result.get("skipped"):
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
