insert into core.stat_definitions (stat_code, description, unit, expected_range_min, expected_range_max, preferred_source_system)
values
  ('possession_pct', 'Team possession share in match', 'pct', 0, 100, null),
  ('shots_total', 'Total shots attempted', 'count', 0, 60, null),
  ('shots_on_target', 'Shots on target', 'count', 0, 25, null),
  ('corners', 'Corner kicks won', 'count', 0, 25, null),
  ('fouls', 'Fouls committed', 'count', 0, 40, null),
  ('offsides', 'Offside infractions', 'count', 0, 15, null),
  ('yellow_cards', 'Yellow cards', 'count', 0, 10, null),
  ('red_cards', 'Red cards', 'count', 0, 4, null),
  ('xg', 'Expected goals created', 'goals', 0, 8, 'SPORTMONKS_XG'),
  ('xga', 'Expected goals conceded', 'goals', 0, 8, 'SPORTMONKS_XG'),
  ('xgot', 'Expected goals on target', 'goals', 0, 8, 'SPORTMONKS_XG'),
  ('npxg', 'Non-penalty expected goals', 'goals', 0, 8, 'SPORTMONKS_XG')
on conflict (stat_code) do update
set description = excluded.description,
    unit = excluded.unit,
    expected_range_min = excluded.expected_range_min,
    expected_range_max = excluded.expected_range_max,
    preferred_source_system = excluded.preferred_source_system;
