from __future__ import annotations

from datetime import datetime, timezone
import unittest

from etl.reconcile import NormalizedMatch, deterministic_match, fuzzy_match


class ReconcileTests(unittest.TestCase):
    def _match(self, kickoff_minute: int, external_id: str = "1") -> NormalizedMatch:
        return NormalizedMatch(
            source_system="FOOTBALL_DATA",
            external_match_id=external_id,
            competition_id="comp",
            season_id="season",
            kickoff_utc=datetime(2025, 1, 1, 12, kickoff_minute, tzinfo=timezone.utc),
            home_team_id="home",
            away_team_id="away",
        )

    def test_fingerprint_is_stable(self) -> None:
        a = self._match(0, "1")
        b = self._match(0, "2")
        self.assertEqual(a.fingerprint(), b.fingerprint())

    def test_deterministic_match(self) -> None:
        candidate = self._match(0, "1")
        existing = [self._match(0, "2")]
        result = deterministic_match(candidate, existing)
        self.assertIsNotNone(result)

    def test_fuzzy_match_within_window(self) -> None:
        candidate = self._match(0, "1")
        existing = [self._match(8, "2")]
        result = fuzzy_match(candidate, existing, max_minutes=10)
        self.assertIsNotNone(result)

    def test_fuzzy_match_outside_window(self) -> None:
        candidate = self._match(0, "1")
        existing = [self._match(20, "2")]
        result = fuzzy_match(candidate, existing, max_minutes=10)
        self.assertIsNone(result)


if __name__ == "__main__":
    unittest.main()
