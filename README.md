# Soccer-Stats

Reference implementation and design docs for a soccer statistics warehouse covering Big 5 leagues + UEFA Champions League.

## Included deliverables
- `SPEC.md` - north-star product/database specification and acceptance queries.
- `SOURCES.md` - provider selection and field-level source mapping.
- `ID_STRATEGY.md` - canonical ID and cross-provider reconciliation strategy.
- `ERD.md` - layered ERD for RAW/CORE/MART.
- `DATA_DICTIONARY.md` - canonical stat codes and table definitions.
- `LATE_ARRIVING_DATA.md` - revision-window and late-data handling policy.
- `etl/` - ETL package structure, starter extract/load/transform implementation, and reconciliation helper.
- `sql/schema/` - migration SQL for RAW/CORE/MART tables.
- `sql/marts/` - mart build SQL with source precedence.

## Quick start (free-source baseline)
1. Create a Postgres database and set `DATABASE_URL`.
2. Get a `FOOTBALL_DATA_API_KEY` token.
3. Configure env:
   ```bash
   cp .env.example .env
   export $(grep -v '^#' .env | xargs)
   ```
4. Initialize database + seed stat definitions:
   ```bash
   make init-db
   make seed-stats
   ```
5. Run pipeline:
   ```bash
   make run-pipeline
   ```

## Developer checks
```bash
make lint
make test
```
