-- Build mart.fact_match_events from core.match_events

select
  match_id,
  coalesce(event_sequence, row_number() over (partition by match_id order by minute, coalesce(second, 0), created_at)) as event_sequence,
  minute,
  second,
  event_type,
  team_id,
  player_name,
  detail
from core.match_events;
