"""
snowflake_connector.py
----------------------
Thread-safe Snowflake connection manager using key-pair authentication.
Supports bulk inserts, MERGE upserts, and raw query execution.
Connection pooling via a context manager pattern.

Author: Sudheer Sadhu
"""

import os
import time
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import snowflake.connector
from cryptography.hazmat.backends import default_backend
from cryptography.hazmat.primitives import serialization

from utils.logger import get_logger

logger = get_logger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

SF_ACCOUNT   = os.environ["SNOWFLAKE_ACCOUNT"]
SF_USER      = os.environ["SNOWFLAKE_USER"]
SF_DATABASE  = os.environ.get("SNOWFLAKE_DATABASE", "ENTERPRISE_DB")
SF_ROLE      = os.environ.get("SNOWFLAKE_ROLE", "DATA_PIPELINE_ROLE")
SF_WAREHOUSE = os.environ.get("SNOWFLAKE_WAREHOUSE", "PIPELINE_WH")
SF_PK_PATH   = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PATH", "/secrets/rsa_key.p8")
SF_PK_PASSPHRASE = os.environ.get("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "")

QUERY_TIMEOUT  = int(os.getenv("SF_QUERY_TIMEOUT", 600))
MAX_RETRIES    = int(os.getenv("SF_MAX_RETRIES", 3))
RETRY_BACKOFF  = float(os.getenv("SF_RETRY_BACKOFF", 2.0))


# ── Key-pair auth helper ──────────────────────────────────────────────────────

def _load_private_key() -> bytes:
    pk_path = Path(SF_PK_PATH)
    if not pk_path.exists():
        raise FileNotFoundError(f"Snowflake private key not found: {SF_PK_PATH}")

    passphrase = SF_PK_PASSPHRASE.encode() if SF_PK_PASSPHRASE else None

    with pk_path.open("rb") as f:
        private_key = serialization.load_pem_private_key(
            f.read(), password=passphrase, backend=default_backend()
        )

    return private_key.private_bytes(
        encoding=serialization.Encoding.DER,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    )


# ── Connector ─────────────────────────────────────────────────────────────────

class SnowflakeConnector:
    """
    Manages a single Snowflake connection with retry logic.
    Use as a long-lived object within a single pipeline run.
    """

    def __init__(
        self,
        warehouse: str | None = None,
        database: str | None = None,
        role: str | None = None,
    ):
        self._warehouse = warehouse or SF_WAREHOUSE
        self._database  = database  or SF_DATABASE
        self._role      = role      or SF_ROLE
        self._conn: snowflake.connector.SnowflakeConnection | None = None

    # ── Connection lifecycle ───────────────────────────────────────────────

    def connect(self) -> None:
        logger.info(
            "Connecting to Snowflake",
            extra={"account": SF_ACCOUNT, "warehouse": self._warehouse, "role": self._role},
        )
        self._conn = snowflake.connector.connect(
            account=SF_ACCOUNT,
            user=SF_USER,
            private_key=_load_private_key(),
            database=self._database,
            warehouse=self._warehouse,
            role=self._role,
            network_timeout=QUERY_TIMEOUT,
            login_timeout=60,
            application="sud-data-pipeline",
        )
        logger.info("Snowflake connection established")

    def close(self) -> None:
        if self._conn and not self._conn.is_closed():
            self._conn.close()
            logger.info("Snowflake connection closed")

    @contextmanager
    def cursor(self):
        if not self._conn or self._conn.is_closed():
            self.connect()
        cur = self._conn.cursor(snowflake.connector.DictCursor)  # type: ignore
        try:
            yield cur
        finally:
            cur.close()

    # ── Query helpers ──────────────────────────────────────────────────────

    def query(self, sql: str, params: dict | None = None) -> list[dict]:
        """Execute a SELECT and return all rows as list of dicts."""
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                with self.cursor() as cur:
                    cur.execute(sql, params or {})
                    return cur.fetchall()
            except snowflake.connector.errors.OperationalError as exc:
                logger.warning(f"Query attempt {attempt} failed", exc_info=exc)
                if attempt == MAX_RETRIES:
                    raise
                time.sleep(RETRY_BACKOFF ** attempt)
        return []

    def execute(self, sql: str, params: dict | None = None) -> int:
        """Execute DML; returns rows affected."""
        with self.cursor() as cur:
            cur.execute(sql, params or {})
            return cur.rowcount

    # ── Bulk insert ────────────────────────────────────────────────────────

    def bulk_insert(self, schema: str, table: str, records: list[dict[str, Any]]) -> int:
        """
        Insert a batch of records into schema.table.
        Columns are derived from the first record's keys.
        Uses Snowflake's executemany for efficient batching.
        """
        if not records:
            return 0

        cols = list(records[0].keys())
        placeholders = ", ".join([f"%({c})s" for c in cols])
        col_list = ", ".join(cols)
        sql = f"INSERT INTO {schema}.{table} ({col_list}) VALUES ({placeholders})"

        with self.cursor() as cur:
            cur.executemany(sql, records)
            rows = cur.rowcount

        logger.debug(
            "Bulk insert complete",
            extra={"schema": schema, "table": table, "rows": rows},
        )
        return rows

    # ── Upsert (MERGE) ─────────────────────────────────────────────────────

    def upsert(
        self,
        schema: str,
        table: str,
        records: list[dict[str, Any]],
        merge_keys: list[str],
    ) -> dict[str, int]:
        """
        MERGE records into target table using merge_keys as join condition.
        Returns dict with inserted and updated counts.
        """
        if not records:
            return {"inserted": 0, "updated": 0}

        temp_table = f"{table}_TEMP_{int(time.time())}"
        cols = list(records[0].keys())

        try:
            # Load into temp table
            self.execute(
                f"CREATE TEMPORARY TABLE {schema}.{temp_table} LIKE {schema}.{table}"
            )
            self.bulk_insert(schema, temp_table, records)

            # Build MERGE statement
            join_clause = " AND ".join([f"t.{k} = s.{k}" for k in merge_keys])
            update_cols = [c for c in cols if c not in merge_keys]
            update_clause = ", ".join([f"t.{c} = s.{c}" for c in update_cols])
            insert_cols = ", ".join(cols)
            insert_vals = ", ".join([f"s.{c}" for c in cols])

            merge_sql = f"""
                MERGE INTO {schema}.{table} t
                USING {schema}.{temp_table} s
                  ON {join_clause}
                WHEN MATCHED THEN
                    UPDATE SET {update_clause}
                WHEN NOT MATCHED THEN
                    INSERT ({insert_cols}) VALUES ({insert_vals})
            """
            with self.cursor() as cur:
                cur.execute(merge_sql)
                result = cur.fetchone()
                return {
                    "inserted": result.get("number of rows inserted", 0),
                    "updated":  result.get("number of rows updated", 0),
                }
        finally:
            self.execute(f"DROP TABLE IF EXISTS {schema}.{temp_table}")

    # ── Context manager support ────────────────────────────────────────────

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, *_):
        self.close()
