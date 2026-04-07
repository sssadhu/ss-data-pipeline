"""
data_quality.py
---------------
Automated data quality checks for post-load validation.
Covers row count reconciliation, null checks, schema drift,
duplicate detection, and freshness assertions.

Results are logged and optionally written to a Snowflake audit table.

Author: Sudheer Sadhu
"""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import TYPE_CHECKING

from utils.logger import get_logger

if TYPE_CHECKING:
    from utils.snowflake_connector import SnowflakeConnector

logger = get_logger(__name__)


class CheckStatus(str, Enum):
    PASS = "PASS"
    WARN = "WARN"
    FAIL = "FAIL"


@dataclass
class QualityResult:
    check_name: str
    table: str
    status: CheckStatus
    message: str
    details: dict = field(default_factory=dict)
    checked_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def is_ok(self) -> bool:
        return self.status != CheckStatus.FAIL

    def to_dict(self) -> dict:
        return {
            "check_name": self.check_name,
            "table": self.table,
            "status": self.status.value,
            "message": self.message,
            "details": json.dumps(self.details),
            "checked_at": self.checked_at,
        }


class DataQualityError(Exception):
    """Raised when a FAIL-level quality check is encountered and raise_on_fail=True."""


# ── Checker ───────────────────────────────────────────────────────────────────

class DataQualityChecker:
    """
    Runs data quality assertions against Snowflake tables.

    Usage:
        dq = DataQualityChecker(sf_connector, raise_on_fail=True)
        dq.check_row_count(expected=1000, actual=999, table="STAGING.CLAIMS")
        dq.check_nulls(table="STAGING.CLAIMS", columns=["CLAIM_ID", "MEMBER_ID"])
        dq.check_duplicates(table="STAGING.CLAIMS", key_columns=["CLAIM_ID"])
        dq.summary()
    """

    def __init__(
        self,
        sf: SnowflakeConnector | None = None,
        raise_on_fail: bool = False,
        persist_results: bool = False,
        audit_table: str = "PIPELINE_AUDIT.DQ_RESULTS",
    ):
        self._sf = sf
        self._raise_on_fail = raise_on_fail
        self._persist = persist_results and sf is not None
        self._audit_table = audit_table
        self._results: list[QualityResult] = []

    # ── Public checks ──────────────────────────────────────────────────────

    def check_row_count(
        self,
        expected: int,
        actual: int,
        table: str,
        tolerance_pct: float = 0.01,
    ) -> QualityResult:
        """
        Passes if actual is within tolerance_pct of expected.
        Warns if actual < expected (missing rows).
        Fails if actual == 0 when expected > 0.
        """
        if expected == 0 and actual == 0:
            return self._record(QualityResult(
                check_name="row_count",
                table=table,
                status=CheckStatus.PASS,
                message="Both source and target have 0 rows.",
            ))

        if actual == 0 and expected > 0:
            return self._record(QualityResult(
                check_name="row_count",
                table=table,
                status=CheckStatus.FAIL,
                message=f"Target has 0 rows but expected {expected}.",
                details={"expected": expected, "actual": actual},
            ))

        diff_pct = abs(expected - actual) / max(expected, 1)
        if diff_pct <= tolerance_pct:
            status = CheckStatus.PASS
            msg = f"Row count OK: {actual}/{expected} ({diff_pct:.2%} diff)"
        else:
            status = CheckStatus.WARN if actual < expected else CheckStatus.PASS
            msg = f"Row count mismatch: expected {expected}, got {actual} ({diff_pct:.2%} diff)"

        return self._record(QualityResult(
            check_name="row_count",
            table=table,
            status=status,
            message=msg,
            details={"expected": expected, "actual": actual, "diff_pct": round(diff_pct, 4)},
        ))

    def check_nulls(
        self,
        table: str,
        columns: list[str],
        fail_threshold: int = 0,
    ) -> list[QualityResult]:
        """Check for NULLs in required columns. Requires a live SF connection."""
        if not self._sf:
            logger.warning("check_nulls skipped: no Snowflake connector provided")
            return []

        results = []
        for col in columns:
            rows = self._sf.query(
                f"SELECT COUNT(*) AS null_count FROM {table} WHERE {col} IS NULL"
            )
            null_count = rows[0]["NULL_COUNT"] if rows else 0
            status = CheckStatus.FAIL if null_count > fail_threshold else CheckStatus.PASS
            result = self._record(QualityResult(
                check_name=f"null_check.{col}",
                table=table,
                status=status,
                message=f"Column {col}: {null_count} NULLs found (threshold={fail_threshold})",
                details={"column": col, "null_count": null_count},
            ))
            results.append(result)
        return results

    def check_duplicates(
        self,
        table: str,
        key_columns: list[str],
        fail_threshold: int = 0,
    ) -> QualityResult:
        """Detect duplicate rows based on key_columns. Requires a live SF connection."""
        if not self._sf:
            logger.warning("check_duplicates skipped: no Snowflake connector provided")
            return QualityResult("duplicate_check", table, CheckStatus.WARN, "No connector")

        key_expr = ", ".join(key_columns)
        rows = self._sf.query(
            f"""
            SELECT COUNT(*) AS dup_count
            FROM (
                SELECT {key_expr}, COUNT(*) AS cnt
                FROM {table}
                GROUP BY {key_expr}
                HAVING cnt > 1
            )
            """
        )
        dup_count = rows[0]["DUP_COUNT"] if rows else 0
        status = CheckStatus.FAIL if dup_count > fail_threshold else CheckStatus.PASS
        return self._record(QualityResult(
            check_name="duplicate_check",
            table=table,
            status=status,
            message=f"{dup_count} duplicate key groups found on [{key_expr}]",
            details={"key_columns": key_columns, "duplicate_groups": dup_count},
        ))

    def check_freshness(
        self,
        table: str,
        timestamp_column: str,
        max_age_hours: float = 24.0,
    ) -> QualityResult:
        """Assert that the most recent record is within max_age_hours."""
        if not self._sf:
            return QualityResult("freshness", table, CheckStatus.WARN, "No connector")

        rows = self._sf.query(
            f"SELECT DATEDIFF('hour', MAX({timestamp_column}), CURRENT_TIMESTAMP()) AS age_hours FROM {table}"
        )
        age_hours = rows[0]["AGE_HOURS"] if rows else None
        if age_hours is None:
            return self._record(QualityResult(
                check_name="freshness",
                table=table,
                status=CheckStatus.WARN,
                message="Could not determine data freshness (table may be empty)",
            ))

        status = CheckStatus.FAIL if age_hours > max_age_hours else CheckStatus.PASS
        return self._record(QualityResult(
            check_name="freshness",
            table=table,
            status=status,
            message=f"Most recent record is {age_hours:.1f}h old (max allowed: {max_age_hours}h)",
            details={"age_hours": age_hours, "max_age_hours": max_age_hours},
        ))

    # ── Summary ────────────────────────────────────────────────────────────

    def summary(self) -> dict:
        total  = len(self._results)
        passed = sum(1 for r in self._results if r.status == CheckStatus.PASS)
        warned = sum(1 for r in self._results if r.status == CheckStatus.WARN)
        failed = sum(1 for r in self._results if r.status == CheckStatus.FAIL)

        logger.info(
            "DQ Summary",
            extra={"total": total, "passed": passed, "warned": warned, "failed": failed},
        )
        return {"total": total, "passed": passed, "warned": warned, "failed": failed}

    def failed_checks(self) -> list[QualityResult]:
        return [r for r in self._results if r.status == CheckStatus.FAIL]

    # ── Internal ───────────────────────────────────────────────────────────

    def _record(self, result: QualityResult) -> QualityResult:
        self._results.append(result)
        log_fn = logger.error if result.status == CheckStatus.FAIL else (
            logger.warning if result.status == CheckStatus.WARN else logger.info
        )
        log_fn(
            f"DQ [{result.status.value}] {result.check_name} on {result.table}: {result.message}",
            extra=result.details,
        )

        if self._persist and self._sf:
            try:
                self._sf.bulk_insert(
                    schema=self._audit_table.split(".")[0],
                    table=self._audit_table.split(".")[1],
                    records=[result.to_dict()],
                )
            except Exception as exc:
                logger.warning("Failed to persist DQ result", exc_info=exc)

        if self._raise_on_fail and result.status == CheckStatus.FAIL:
            raise DataQualityError(result.message)

        return result
