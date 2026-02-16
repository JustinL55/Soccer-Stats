.PHONY: init-db seed-stats run-pipeline lint test

init-db:
	psql "$${DATABASE_URL}" -f sql/schema/001_init.sql

seed-stats:
	psql "$${DATABASE_URL}" -f sql/schema/002_seed_stat_definitions.sql

run-pipeline:
	python -m etl.run_pipeline

lint:
	python -m py_compile etl/common/config.py etl/common/db.py etl/extract/football_data.py etl/load_raw/api_responses.py etl/transform_core/bootstrap.py etl/reconcile.py etl/run_pipeline.py

test:
	python -m unittest discover -s tests -p 'test_*.py'
