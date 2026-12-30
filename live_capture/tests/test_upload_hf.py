"""Unit tests for Track B Hugging Face upload (offline; HfApi is mocked)."""
from __future__ import annotations

import json
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))

import upload_hf  # noqa: E402

SUFFIX = "20261230T201500Z_4242"
MATCH_A = "20261229_401879192_Everton_vs_Manchester_City"
MATCH_B = "20261230_401879200_Arsenal_vs_Chelsea"


def _write_parquet(path: Path, rows: int = 1) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"n": list(range(rows))}), path)


def _match_tree(root: Path, league: str = "epl", name: str = MATCH_A) -> Path:
    match_dir = root / league / name
    (match_dir / "public").mkdir(parents=True)
    (match_dir / "local_kalshi").mkdir(parents=True)
    (match_dir / "manifest.json").write_text(json.dumps({"espn_event_id": name.split("_")[1], "league": league}))
    _write_parquet(match_dir / "public" / "polymarket_orderbook.parquet", 3)
    _write_parquet(match_dir / "public" / "espn_live_stats.parquet", 2)
    _write_parquet(match_dir / "local_kalshi" / "kalshi_orderbook.parquet", 4)
    (match_dir / "public" / "polymarket_orderbook.jsonl").write_text("{}\n")
    parts = match_dir / "public" / "polymarket_orderbook"
    parts.mkdir()
    _write_parquet(parts / "part-00001.parquet", 3)
    (match_dir / "local_kalshi" / "README.txt").write_text("local only\n")
    return match_dir


def _api(private=True, error=None):
    api = MagicMock()
    if error is not None:
        api.repo_info.side_effect = error
    else:
        api.repo_info.return_value = SimpleNamespace(private=private)
    api.create_commit.return_value = SimpleNamespace(commit_url="https://example.test")
    return api


def _commit_ops(api) -> list[tuple[str, str, str]]:
    out = []
    for call in api.create_commit.call_args_list:
        repo = call.kwargs["repo_id"]
        for op in call.kwargs["operations"]:
            out.append((repo, op.path_in_repo, str(op.path_or_fileobj)))
    return out


def _paths_for(api, repo_id: str) -> list[str]:
    return [path for repo, path, _ in _commit_ops(api) if repo == repo_id]


def test_missing_hf_token_exits_zero(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("HF_TOKEN", raising=False)
    _match_tree(tmp_path)
    rc = upload_hf.main(["--data", str(tmp_path)])
    assert rc == 0
    assert "HF_TOKEN is missing or empty" in capsys.readouterr().out


def test_empty_hf_token_skips_upload(tmp_path, monkeypatch):
    monkeypatch.setenv("HF_TOKEN", "   ")
    api = _api()
    result = upload_hf.upload_captures(tmp_path, api=api, token="  ")
    assert result["skipped"] is True
    api.create_commit.assert_not_called()
    api.upload_file.assert_not_called()
    api.repo_info.assert_not_called()


def test_public_upload_excludes_local_kalshi_jsonl_and_parts(tmp_path):
    match_dir = _match_tree(tmp_path)
    api = _api(private=True)
    result = upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False, run_suffix=SUFFIX)
    assert result["skipped"] is False
    public = _paths_for(api, upload_hf.DEFAULT_PUBLIC_REPO)
    assert public == [
        f"live_capture/epl/{MATCH_A}/manifest_{SUFFIX}.json",
        f"live_capture/epl/{MATCH_A}/public/espn_live_stats_{SUFFIX}.parquet",
        f"live_capture/epl/{MATCH_A}/public/polymarket_orderbook_{SUFFIX}.parquet",
    ]
    assert all("local_kalshi" not in path for path in public)
    assert all(not path.endswith(".jsonl") for path in public)
    assert all("part-" not in path for path in public)
    public_locals = [local for repo, _, local in _commit_ops(api) if repo == upload_hf.DEFAULT_PUBLIC_REPO]
    assert all("local_kalshi" not in p for p in public_locals)
    kalshi = _paths_for(api, upload_hf.DEFAULT_KALSHI_REPO)
    assert f"live_capture/epl/{MATCH_A}/local_kalshi/kalshi_orderbook_{SUFFIX}.parquet" in kalshi
    assert f"live_capture/epl/{MATCH_A}/manifest_{SUFFIX}.json" in kalshi
    api.upload_file.assert_not_called()
    assert match_dir.exists()


def test_uploads_are_batched_into_one_commit_per_repo(tmp_path):
    _match_tree(tmp_path, name=MATCH_A)
    _match_tree(tmp_path, league="ucl", name=MATCH_B)
    api = _api(private=True)
    upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False, run_suffix=SUFFIX)
    repos = [call.kwargs["repo_id"] for call in api.create_commit.call_args_list]
    assert repos.count(upload_hf.DEFAULT_PUBLIC_REPO) == 1
    assert repos.count(upload_hf.DEFAULT_KALSHI_REPO) == 1
    assert api.create_commit.call_count == 2
    api.upload_file.assert_not_called()
    public_ops = api.create_commit.call_args_list[0].kwargs["operations"]
    kalshi_ops = api.create_commit.call_args_list[1].kwargs["operations"]
    assert len(public_ops) == 6  # 2 matches * (manifest + 2 public tables)
    assert len(kalshi_ops) == 4  # 2 matches * (manifest + kalshi table)
    assert all(SUFFIX in op.path_in_repo for op in public_ops + kalshi_ops)


def test_run_suffix_uses_github_run_id(monkeypatch):
    monkeypatch.setenv("GITHUB_RUN_ID", "987654321")
    suffix = upload_hf.upload_suffix(run_id=upload_hf.capture_run_id())
    assert suffix.endswith("_987654321")
    assert upload_hf.capture_run_id() == "987654321"


def test_two_runs_do_not_reuse_remote_paths(tmp_path):
    _match_tree(tmp_path)
    api1 = _api(private=True)
    api2 = _api(private=True)
    upload_hf.upload_captures(tmp_path, api=api1, token="hf_test", compact=False, run_suffix="20261230T180000Z_run1")
    upload_hf.upload_captures(tmp_path, api=api2, token="hf_test", compact=False, run_suffix="20261230T210000Z_run2")
    paths1 = {path for _, path, _ in _commit_ops(api1)}
    paths2 = {path for _, path, _ in _commit_ops(api2)}
    assert paths1
    assert paths2
    assert paths1.isdisjoint(paths2)


def test_refuses_kalshi_upload_when_repo_is_not_private(tmp_path):
    _match_tree(tmp_path)
    api = _api(private=False)
    with pytest.raises(upload_hf.KalshiPrivacyError, match="not private"):
        upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False, run_suffix=SUFFIX)
    kalshi_commits = [
        call for call in api.create_commit.call_args_list
        if call.kwargs["repo_id"] == upload_hf.DEFAULT_KALSHI_REPO
    ]
    assert kalshi_commits == []
    public_uploads = _paths_for(api, upload_hf.DEFAULT_PUBLIC_REPO)
    assert public_uploads
    assert all("local_kalshi" not in p for p in public_uploads)
    api.repo_info.assert_called_once()
    assert api.repo_info.call_args.kwargs["repo_id"] == upload_hf.DEFAULT_KALSHI_REPO
    assert api.repo_info.call_args.kwargs["repo_type"] == "dataset"
    api.upload_file.assert_not_called()


def test_refuses_kalshi_upload_when_private_flag_missing(tmp_path):
    _match_tree(tmp_path)
    api = _api(private=None)
    with pytest.raises(upload_hf.KalshiPrivacyError, match="not private"):
        upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False, run_suffix=SUFFIX)
    assert all(
        call.kwargs["repo_id"] != upload_hf.DEFAULT_KALSHI_REPO
        for call in api.create_commit.call_args_list
    )


def test_refuses_kalshi_upload_when_repo_info_fails(tmp_path):
    _match_tree(tmp_path)
    api = _api(error=RuntimeError("Repository Not Found"))
    with pytest.raises(upload_hf.KalshiPrivacyError, match="could not verify"):
        upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False, run_suffix=SUFFIX)
    assert all(
        "local_kalshi" not in path or repo != upload_hf.DEFAULT_PUBLIC_REPO
        for repo, path, _ in _commit_ops(api)
    )
    assert all(call.kwargs["repo_id"] != upload_hf.DEFAULT_KALSHI_REPO for call in api.create_commit.call_args_list)


def test_kalshi_upload_uses_env_override_after_private_check(tmp_path, monkeypatch):
    _match_tree(tmp_path)
    monkeypatch.setenv("HF_KALSHI_PRIVATE_REPO", "JustinL55/custom-kalshi-private")
    api = _api(private=True)
    upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False, run_suffix=SUFFIX)
    api.repo_info.assert_called_once_with(
        repo_id="JustinL55/custom-kalshi-private", repo_type="dataset", token="hf_test"
    )
    kalshi_uploads = [
        path for repo, path, _ in _commit_ops(api) if repo == "JustinL55/custom-kalshi-private"
    ]
    assert kalshi_uploads
    assert all("local_kalshi" in path or path.endswith(f"manifest_{SUFFIX}.json") for path in kalshi_uploads)
    assert all(SUFFIX in path for path in kalshi_uploads)


def test_refuses_kalshi_upload_to_public_repo_id(tmp_path):
    _match_tree(tmp_path)
    api = _api(private=True)
    with pytest.raises(upload_hf.KalshiPrivacyError, match="public dataset"):
        upload_hf.upload_captures(
            tmp_path,
            api=api,
            token="hf_test",
            kalshi_repo=upload_hf.DEFAULT_PUBLIC_REPO,
            compact=False,
            run_suffix=SUFFIX,
        )
    api.repo_info.assert_not_called()
    assert all(call.kwargs["repo_id"] == upload_hf.DEFAULT_PUBLIC_REPO for call in api.create_commit.call_args_list)
    assert all("local_kalshi" not in path for _, path, _ in _commit_ops(api))


def test_privacy_failure_main_exits_nonzero(tmp_path, monkeypatch):
    _match_tree(tmp_path)
    monkeypatch.setenv("HF_TOKEN", "hf_test")
    api = _api(private=False)
    original = upload_hf.upload_captures

    def fake_upload(data_root, **kwargs):
        return original(data_root, api=api, token="hf_test", compact=False, run_suffix=SUFFIX)

    monkeypatch.setattr(upload_hf, "upload_captures", fake_upload)
    rc = upload_hf.main(["--data", str(tmp_path), "--no-compact"])
    assert rc == 2


def test_compact_builds_missing_parquet_from_parts(tmp_path):
    match_dir = tmp_path / "ucl" / "20261230_1_Home_vs_Away"
    parts = match_dir / "public" / "espn_live_stats"
    parts.mkdir(parents=True)
    _write_parquet(parts / "part-00001.parquet", 2)
    _write_parquet(parts / "part-00002.parquet", 3)
    (match_dir / "manifest.json").write_text("{}")
    n = upload_hf.compact_captures(tmp_path)
    assert n >= 1
    table = pq.read_table(match_dir / "public" / "espn_live_stats.parquet")
    assert table.num_rows == 5
