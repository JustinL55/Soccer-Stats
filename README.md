# Soccer-Stats

Reference implementation and design docs for a soccer statistics warehouse covering Big 5 leagues + UEFA Champions League.

## Included deliverables
- `SPEC.md` - north-star product/database specification and acceptance queries.
- `SOURCES.md` - provider selection and field-level source mapping.
- `ID_STRATEGY.md` - canonical ID and cross-provider reconciliation strategy.
- `ERD.md` - layered ERD for RAW/CORE/MART.
- `DATA_DICTIONARY.md` - canonical stat codes and table definitions.
- `LATE_ARRIVING_DATA.md` - revision-window and late-data handling policy.
- `etl/` - ETL package structure and reconciliation helper.
- `sql/marts/fact_match_team.sql` - mart build SQL with source precedence.
