"""Unit tests for daemon --run-for drain behavior (offline)."""
from __future__ import annotations

import sys
from pathlib import Path

HERE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(HERE))

from recorder import (  # noqa: E402
    accepting_new_matches,
    build_parser,
    drain_buffer_seconds,
    remaining_runtime_seconds,
    should_exit_after_drain,
)


def test_drain_buffer_defaults_to_max_match_hours():
    assert drain_buffer_seconds(None, None, 3.5) is None
    assert drain_buffer_seconds(19800, None, 3.5) == 3.5 * 3600
    assert drain_buffer_seconds(19800, 2.0, 3.5) == 2.0 * 3600


def test_new_matches_stop_when_remaining_runtime_below_drain():
    drain = drain_buffer_seconds(19800, None, 3.5)
    remaining_ok = remaining_runtime_seconds(0.0, 19800, 19800 - drain)
    remaining_short = remaining_runtime_seconds(0.0, 19800, 19800 - drain + 1)
    assert accepting_new_matches(remaining_ok, drain) is True
    assert accepting_new_matches(remaining_short, drain) is False
    assert accepting_new_matches(None, drain) is True


def test_drain_exits_only_after_active_matches_finish():
    assert should_exit_after_drain(allow_new=False, active_count=2) is False
    assert should_exit_after_drain(allow_new=False, active_count=0) is True
    assert should_exit_after_drain(allow_new=True, active_count=0) is False


def test_daemon_parser_accepts_drain_hours():
    args = build_parser().parse_args(["daemon", "--run-for", "19800", "--drain-hours", "3.5"])
    assert args.run_for == 19800
    assert args.drain_hours == 3.5
    defaults = build_parser().parse_args(["daemon"])
    assert defaults.drain_hours is None
    assert defaults.max_match_hours == 3.5
