-- Build mart.fact_match_team from core.match_team_stats with source precedence.
-- Example model can be adapted for dbt (as incremental) or direct SQL job.

with ranked as (
  select
    s.match_id,
    s.team_id,
    s.stat_code,
    s.value_numeric,
    s.source_system,
    row_number() over (
      partition by s.match_id, s.team_id, s.stat_code
      order by
        case
          when d.preferred_source_system is not null and s.source_system = d.preferred_source_system then 1
          when s.stat_code in ('xg', 'xga', 'xgot', 'npxg') and s.source_system = 'SPORTMONKS_XG' then 2
          when s.stat_code in ('xg', 'xga', 'xgot', 'npxg') and s.source_system = 'UNDERSTAT' then 3
          when s.stat_code not in ('xg', 'xga', 'xgot', 'npxg') and s.source_system = 'FOOTBALL_DATA' then 2
          else 9
        end
    ) as source_rank
  from core.match_team_stats s
  left join core.stat_definitions d
    on d.stat_code = s.stat_code
),
chosen as (
  select *
  from ranked
  where source_rank = 1
)
select
  match_id,
  team_id,
  max(case when stat_code = 'possession_pct' then value_numeric end) as possession_pct,
  max(case when stat_code = 'shots_total' then value_numeric end)::int as shots_total,
  max(case when stat_code = 'shots_on_target' then value_numeric end)::int as shots_on_target,
  max(case when stat_code = 'corners' then value_numeric end)::int as corners,
  max(case when stat_code = 'fouls' then value_numeric end)::int as fouls,
  max(case when stat_code = 'offsides' then value_numeric end)::int as offsides,
  max(case when stat_code = 'yellow_cards' then value_numeric end)::int as yellow_cards,
  max(case when stat_code = 'red_cards' then value_numeric end)::int as red_cards,
  max(case when stat_code = 'xg' then value_numeric end) as xg,
  max(case when stat_code = 'xga' then value_numeric end) as xga,
  max(case when stat_code = 'xgot' then value_numeric end) as xgot,
  max(case when stat_code = 'npxg' then value_numeric end) as npxg
from chosen
group by 1,2;
