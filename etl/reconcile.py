"""Cross-provider match reconciliation utilities.

Deterministic first, then fuzzy fallback, then manual overrides.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
from typing import Optional


@dataclass(frozen=True)
class NormalizedMatch:
    source_system: str
    external_match_id: str
    competition_id: str
    season_id: str
    kickoff_utc: datetime
    home_team_id: str
    away_team_id: str

    def kickoff_minute(self) -> datetime:
        return self.kickoff_utc.astimezone(timezone.utc).replace(second=0, microsecond=0)

    def fingerprint(self) -> str:
        raw = "|".join(
            [
                self.competition_id,
                self.season_id,
                self.kickoff_minute().isoformat(),
                self.home_team_id,
                self.away_team_id,
            ]
        )
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def deterministic_match(candidate: NormalizedMatch, existing: list[NormalizedMatch]) -> Optional[NormalizedMatch]:
    """Return exact canonical match candidate when deterministic keys align."""
    for row in existing:
        if (
            row.competition_id == candidate.competition_id
            and row.season_id == candidate.season_id
            and row.kickoff_minute() == candidate.kickoff_minute()
            and row.home_team_id == candidate.home_team_id
            and row.away_team_id == candidate.away_team_id
        ):
            return row
    return None


def fuzzy_match(candidate: NormalizedMatch, existing: list[NormalizedMatch], max_minutes: int = 10) -> Optional[NormalizedMatch]:
    """Fallback match on same teams + kickoff tolerance window."""
    for row in existing:
        if row.home_team_id != candidate.home_team_id or row.away_team_id != candidate.away_team_id:
            continue
        delta = abs((row.kickoff_minute() - candidate.kickoff_minute()).total_seconds()) / 60
        if delta <= max_minutes:
            return row
    return None
