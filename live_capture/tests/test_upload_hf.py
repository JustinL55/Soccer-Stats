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


def _write_parquet(path: Path, rows: int = 1) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"n": list(range(rows))}), path)


def _match_tree(root: Path, league: str = "epl", name: str = "20261229_401879192_Everton_vs_Manchester_City") -> Path:
    match_dir = root / league / name
    (match_dir / "public").mkdir(parents=True)
    (match_dir / "local_kalshi").mkdir(parents=True)
    (match_dir / "manifest.json").write_text(json.dumps({"espn_event_id": "401879192", "league": league}))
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
    api.upload_file.return_value = SimpleNamespace(commit_url="https://example.test")
    return api


def _uploaded_paths(api) -> list[tuple[str, str]]:
    out = []
    for call in api.upload_file.call_args_list:
        kwargs = call.kwargs
        out.append((kwargs["repo_id"], kwargs["path_in_repo"]))
    return out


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
    api.upload_file.assert_not_called()
    api.repo_info.assert_not_called()


def test_public_upload_excludes_local_kalshi_jsonl_and_parts(tmp_path):
    match_dir = _match_tree(tmp_path)
    api = _api(private=True)
    result = upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False)
    assert result["skipped"] is False
    uploaded = _uploaded_paths(api)
    public = [path for repo, path in uploaded if repo == upload_hf.DEFAULT_PUBLIC_REPO]
    assert public == [
        "live_capture/epl/20261229_401879192_Everton_vs_Manchester_City/manifest.json",
        "live_capture/epl/20261229_401879192_Everton_vs_Manchester_City/public/espn_live_stats.parquet",
        "live_capture/epl/20261229_401879192_Everton_vs_Manchester_City/public/polymarket_orderbook.parquet",
    ]
    assert all("local_kalshi" not in path for path in public)
    assert all(not path.endswith(".jsonl") for path in public)
    assert all("part-" not in path for path in public)
    public_locals = [
        call.kwargs["path_or_fileobj"]
        for call in api.upload_file.call_args_list
        if call.kwargs["repo_id"] == upload_hf.DEFAULT_PUBLIC_REPO
    ]
    assert all("local_kalshi" not in p for p in public_locals)
    kalshi = [path for repo, path in uploaded if repo == upload_hf.DEFAULT_KALSHI_REPO]
    assert "live_capture/epl/20261229_401879192_Everton_vs_Manchester_City/local_kalshi/kalshi_orderbook.parquet" in kalshi
    assert match_dir.exists()


def test_refuses_kalshi_upload_when_repo_is_not_private(tmp_path):
    _match_tree(tmp_path)
    api = _api(private=False)
    with pytest.raises(upload_hf.KalshiPrivacyError, match="not private"):
        upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False)
    kalshi_uploads = [
        call for call in api.upload_file.call_args_list
        if call.kwargs["repo_id"] == upload_hf.DEFAULT_KALSHI_REPO
        or "local_kalshi" in call.kwargs["path_in_repo"]
        or "local_kalshi" in call.kwargs["path_or_fileobj"]
    ]
    assert kalshi_uploads == []
    public_uploads = [
        call.kwargs["path_in_repo"]
        for call in api.upload_file.call_args_list
        if call.kwargs["repo_id"] == upload_hf.DEFAULT_PUBLIC_REPO
    ]
    assert public_uploads
    assert all("local_kalshi" not in p for p in public_uploads)
    api.repo_info.assert_called_once()
    assert api.repo_info.call_args.kwargs["repo_id"] == upload_hf.DEFAULT_KALSHI_REPO
    assert api.repo_info.call_args.kwargs["repo_type"] == "dataset"


def test_refuses_kalshi_upload_when_private_flag_missing(tmp_path):
    _match_tree(tmp_path)
    api = _api(private=None)
    with pytest.raises(upload_hf.KalshiPrivacyError, match="not private"):
        upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False)
    assert all(
        call.kwargs["repo_id"] != upload_hf.DEFAULT_KALSHI_REPO
        for call in api.upload_file.call_args_list
    )


def test_refuses_kalshi_upload_when_repo_info_fails(tmp_path):
    _match_tree(tmp_path)
    api = _api(error=RuntimeError("Repository Not Found"))
    with pytest.raises(upload_hf.KalshiPrivacyError, match="could not verify"):
        upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False)
    assert all(
        "local_kalshi" not in call.kwargs["path_in_repo"]
        or call.kwargs["repo_id"] != upload_hf.DEFAULT_PUBLIC_REPO
        for call in api.upload_file.call_args_list
    )
    assert all(call.kwargs["repo_id"] != upload_hf.DEFAULT_KALSHI_REPO for call in api.upload_file.call_args_list)


def test_kalshi_upload_uses_env_override_after_private_check(tmp_path, monkeypatch):
    _match_tree(tmp_path)
    monkeypatch.setenv("HF_KALSHI_PRIVATE_REPO", "JustinL55/custom-kalshi-private")
    api = _api(private=True)
    upload_hf.upload_captures(tmp_path, api=api, token="hf_test", compact=False)
    api.repo_info.assert_called_once_with(
        repo_id="JustinL55/custom-kalshi-private", repo_type="dataset", token="hf_test"
    )
    kalshi_uploads = [
        call.kwargs for call in api.upload_file.call_args_list
        if call.kwargs["repo_id"] == "JustinL55/custom-kalshi-private"
    ]
    assert kalshi_uploads
    assert all("local_kalshi" in k["path_in_repo"] or k["path_in_repo"].endswith("manifest.json") for k in kalshi_uploads)
    assert all(
        call.kwargs["repo_id"] != "JustinL55/custom-kalshi-private" or "local_kalshi" in call.kwargs["path_or_fileobj"]
        or call.kwargs["path_in_repo"].endswith("manifest.json")
        for call in api.upload_file.call_args_list
    )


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
        )
    api.repo_info.assert_not_called()
    assert all(call.kwargs["repo_id"] == upload_hf.DEFAULT_PUBLIC_REPO for call in api.upload_file.call_args_list)
    assert all("local_kalshi" not in call.kwargs["path_in_repo"] for call in api.upload_file.call_args_list)


def test_privacy_failure_main_exits_nonzero(tmp_path, monkeypatch):
    _match_tree(tmp_path)
    monkeypatch.setenv("HF_TOKEN", "hf_test")
    api = _api(private=False)
    original = upload_hf.upload_captures

    def fake_upload(data_root, **kwargs):
        return original(data_root, api=api, token="hf_test", compact=False)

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
