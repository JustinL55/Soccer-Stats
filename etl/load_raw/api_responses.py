from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from typing import Any

import psycopg


INSERT_SQL = """
insert into raw.api_responses (
  source_system,
  endpoint,
  request_params,
  fetched_at,
  http_status,
  payload,
  payload_hash
)
values (
  %(source_system)s,
  %(endpoint)s,
  %(request_params)s::jsonb,
  %(fetched_at)s,
  %(http_status)s,
  %(payload)s::jsonb,
  %(payload_hash)s
)
on conflict (source_system, endpoint, payload_hash)
do nothing;
"""


def payload_hash(payload: dict[str, Any]) -> str:
    canon = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode("utf-8")).hexdigest()


def insert_raw_response(conn: psycopg.Connection, record: dict[str, Any]) -> None:
    to_insert = {
        **record,
        "request_params": json.dumps(record.get("request_params", {})),
        "payload": json.dumps(record.get("payload", {})),
        "fetched_at": datetime.now(timezone.utc),
        "payload_hash": payload_hash(record.get("payload", {})),
    }
    with conn.cursor() as cur:
        cur.execute(INSERT_SQL, to_insert)
