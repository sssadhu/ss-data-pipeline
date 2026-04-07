"""
claims_pipeline.py
------------------
Medicare / Medicaid Claims ETL Pipeline.

Reads raw claims from the Snowflake STAGING layer, applies CMS business rules,
deduplication, and HCC (Hierarchical Condition Category) enrichment, then loads
into the Integration Layer for Risk Adjustment Calculator downstream consumption.

Layers:
  STAGING.FHIR_CLAIM_RAW  →  INTEGRATION.CLAIMS_FACT  →  ACCESS.V_RISK_ADJUSTED_CLAIMS

Author: Sudheer Sadhu
"""

import os
from datetime import datetime, timezone

from utils.snowflake_connector import SnowflakeConnector
from utils.data_quality import DataQualityChecker
from utils.logger import get_logger

logger = get_logger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

BATCH_SIZE     = int(os.getenv("CLAIMS_BATCH_SIZE", 10_000))
LOOKBACK_DAYS  = int(os.getenv("CLAIMS_LOOKBACK_DAYS", 1))


# ── SQL Templates ─────────────────────────────────────────────────────────────

# Step 1: Deduplicate raw claims (keep latest version per claim ID)
DEDUP_SQL = """
CREATE OR REPLACE TEMPORARY TABLE STAGING.CLAIMS_DEDUPED AS
SELECT *
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY FHIR_ID
            ORDER BY LAST_UPDATED DESC, _INGESTED_AT DESC
        ) AS rn
    FROM STAGING.FHIR_CLAIM_RAW
    WHERE _INGESTED_AT >= DATEADD('day', -{lookback_days}, CURRENT_TIMESTAMP())
)
WHERE rn = 1
"""

# Step 2: Parse and enrich claims with CMS business rules
TRANSFORM_SQL = """
CREATE OR REPLACE TEMPORARY TABLE STAGING.CLAIMS_TRANSFORMED AS
SELECT
    -- Keys
    c.FHIR_ID                                        AS CLAIM_ID,
    c.PATIENT_REF                                    AS MEMBER_ID,
    COALESCE(m.MEMBER_KEY, -1)                       AS MEMBER_KEY,

    -- Claim attributes
    c.CLAIM_TYPE                                     AS CLAIM_TYPE_CD,
    ct.CLAIM_TYPE_DESC,
    c.CLAIM_STATUS,
    c.CLAIM_USE,

    -- Dates
    TRY_TO_DATE(c.BILLABLE_START)                   AS SERVICE_START_DT,
    TRY_TO_DATE(c.BILLABLE_END)                     AS SERVICE_END_DT,
    YEAR(TRY_TO_DATE(c.BILLABLE_START))             AS SERVICE_YEAR,
    MONTH(TRY_TO_DATE(c.BILLABLE_START))            AS SERVICE_MONTH,

    -- Financials
    COALESCE(c.TOTAL_VALUE, 0)                      AS BILLED_AMOUNT,
    COALESCE(c.TOTAL_CURRENCY, 'USD')               AS CURRENCY_CD,

    -- CMS program
    CASE
        WHEN c.CLAIM_TYPE IN ('institutional', 'professional') AND m.PROGRAM = 'MEDICARE'
            THEN 'MEDICARE'
        WHEN c.CLAIM_TYPE IN ('oral', 'pharmacy') AND m.PROGRAM = 'MEDICAID'
            THEN 'MEDICAID'
        ELSE 'UNKNOWN'
    END                                              AS CMS_PROGRAM,

    -- HCC enrichment (joined from ICD→HCC crosswalk)
    h.HCC_CODE,
    h.HCC_DESCRIPTION,
    h.RAF_WEIGHT                                     AS RISK_ADJUSTMENT_FACTOR,

    -- Audit
    c._INGESTED_AT                                   AS SOURCE_INGESTED_AT,
    CURRENT_TIMESTAMP()                              AS TRANSFORMED_AT

FROM STAGING.CLAIMS_DEDUPED c

LEFT JOIN INTEGRATION.DIM_MEMBER m
    ON REPLACE(c.PATIENT_REF, 'Patient/', '') = m.FHIR_PATIENT_ID

LEFT JOIN REFERENCE.CLAIM_TYPE_LOOKUP ct
    ON c.CLAIM_TYPE = ct.CLAIM_TYPE_CD

-- Join ICD codes extracted from raw JSON to HCC crosswalk
LEFT JOIN LATERAL (
    SELECT
        icd.value:code::VARCHAR AS icd_code
    FROM STAGING.CLAIMS_DEDUPED c2,
         LATERAL FLATTEN(input => PARSE_JSON(c2.RAW_JSON):diagnosis) icd
    WHERE c2.FHIR_ID = c.FHIR_ID
    LIMIT 1
) icd_codes ON TRUE

LEFT JOIN REFERENCE.ICD_HCC_CROSSWALK h
    ON icd_codes.icd_code = h.ICD_CODE
   AND h.MODEL_YEAR = YEAR(CURRENT_DATE())

WHERE c.CLAIM_STATUS IN ('active', 'cancelled', 'entered-in-error') = FALSE
  AND c.CLAIM_STATUS = 'active'
"""

# Step 3: Merge into Integration layer fact table
MERGE_SQL = """
MERGE INTO INTEGRATION.CLAIMS_FACT t
USING STAGING.CLAIMS_TRANSFORMED s
  ON t.CLAIM_ID = s.CLAIM_ID

WHEN MATCHED AND (
    t.BILLED_AMOUNT  != s.BILLED_AMOUNT  OR
    t.CLAIM_STATUS   != s.CLAIM_STATUS   OR
    t.HCC_CODE       IS DISTINCT FROM s.HCC_CODE
) THEN UPDATE SET
    CLAIM_STATUS           = s.CLAIM_STATUS,
    BILLED_AMOUNT          = s.BILLED_AMOUNT,
    HCC_CODE               = s.HCC_CODE,
    HCC_DESCRIPTION        = s.HCC_DESCRIPTION,
    RISK_ADJUSTMENT_FACTOR = s.RISK_ADJUSTMENT_FACTOR,
    TRANSFORMED_AT         = s.TRANSFORMED_AT,
    _UPDATED_AT            = CURRENT_TIMESTAMP()

WHEN NOT MATCHED THEN INSERT (
    CLAIM_ID, MEMBER_ID, MEMBER_KEY, CLAIM_TYPE_CD, CLAIM_TYPE_DESC,
    CLAIM_STATUS, CLAIM_USE, SERVICE_START_DT, SERVICE_END_DT,
    SERVICE_YEAR, SERVICE_MONTH, BILLED_AMOUNT, CURRENCY_CD,
    CMS_PROGRAM, HCC_CODE, HCC_DESCRIPTION, RISK_ADJUSTMENT_FACTOR,
    SOURCE_INGESTED_AT, TRANSFORMED_AT, _UPDATED_AT
) VALUES (
    s.CLAIM_ID, s.MEMBER_ID, s.MEMBER_KEY, s.CLAIM_TYPE_CD, s.CLAIM_TYPE_DESC,
    s.CLAIM_STATUS, s.CLAIM_USE, s.SERVICE_START_DT, s.SERVICE_END_DT,
    s.SERVICE_YEAR, s.SERVICE_MONTH, s.BILLED_AMOUNT, s.CURRENCY_CD,
    s.CMS_PROGRAM, s.HCC_CODE, s.HCC_DESCRIPTION, s.RISK_ADJUSTMENT_FACTOR,
    s.SOURCE_INGESTED_AT, s.TRANSFORMED_AT, CURRENT_TIMESTAMP()
)
"""

# Step 4: Refresh Risk Adjustment summary (feeds RAC downstream)
RISK_ADJUSTMENT_SUMMARY_SQL = """
CREATE OR REPLACE TABLE ACCESS.RISK_ADJUSTMENT_SUMMARY AS
SELECT
    MEMBER_ID,
    MEMBER_KEY,
    CMS_PROGRAM,
    SERVICE_YEAR,

    -- Aggregate HCC scores
    COUNT(DISTINCT HCC_CODE)                              AS DISTINCT_HCC_COUNT,
    SUM(COALESCE(RISK_ADJUSTMENT_FACTOR, 0))             AS TOTAL_RAF_SCORE,
    AVG(COALESCE(RISK_ADJUSTMENT_FACTOR, 0))             AS AVG_RAF_SCORE,

    -- Claims summary
    COUNT(DISTINCT CLAIM_ID)                              AS TOTAL_CLAIMS,
    SUM(BILLED_AMOUNT)                                    AS TOTAL_BILLED,

    -- CMS Risk Adjustment Category (simplified)
    CASE
        WHEN SUM(COALESCE(RISK_ADJUSTMENT_FACTOR, 0)) >= 3.0 THEN 'HIGH'
        WHEN SUM(COALESCE(RISK_ADJUSTMENT_FACTOR, 0)) >= 1.5 THEN 'MEDIUM'
        ELSE 'LOW'
    END                                                   AS RISK_CATEGORY,

    CURRENT_TIMESTAMP()                                   AS REFRESHED_AT
FROM INTEGRATION.CLAIMS_FACT
WHERE SERVICE_YEAR >= YEAR(CURRENT_DATE()) - 2
GROUP BY MEMBER_ID, MEMBER_KEY, CMS_PROGRAM, SERVICE_YEAR
"""


# ── Pipeline ──────────────────────────────────────────────────────────────────

class ClaimsPipeline:

    def __init__(self):
        self.sf = SnowflakeConnector(warehouse="CLAIMS_WH")
        self.dq = DataQualityChecker(sf=self.sf, raise_on_fail=True, persist_results=True)

    def run(self, lookback_days: int = LOOKBACK_DAYS) -> dict:
        run_start = datetime.now(timezone.utc)
        logger.info("Claims ETL pipeline started", extra={"lookback_days": lookback_days})
        stats: dict = {}

        # Step 1: Deduplicate
        logger.info("Step 1/4: Deduplicating raw claims")
        self.sf.execute(DEDUP_SQL.format(lookback_days=lookback_days))
        dedup_count = self.sf.query("SELECT COUNT(*) AS cnt FROM STAGING.CLAIMS_DEDUPED")[0]["CNT"]
        stats["deduped_records"] = dedup_count
        logger.info("Dedup complete", extra={"records": dedup_count})

        # Step 2: Transform + enrich
        logger.info("Step 2/4: Transforming and enriching claims")
        self.sf.execute(TRANSFORM_SQL)
        transformed_count = self.sf.query(
            "SELECT COUNT(*) AS cnt FROM STAGING.CLAIMS_TRANSFORMED"
        )[0]["CNT"]
        stats["transformed_records"] = transformed_count

        # DQ check post-transform
        self.dq.check_row_count(
            expected=dedup_count,
            actual=transformed_count,
            table="STAGING.CLAIMS_TRANSFORMED",
            tolerance_pct=0.02,
        )
        self.dq.check_nulls(
            table="STAGING.CLAIMS_TRANSFORMED",
            columns=["CLAIM_ID", "MEMBER_ID", "SERVICE_START_DT"],
        )

        # Step 3: Merge into fact table
        logger.info("Step 3/4: Merging into INTEGRATION.CLAIMS_FACT")
        self.sf.execute(MERGE_SQL)
        stats["merge_complete"] = True

        # Step 4: Refresh Risk Adjustment summary
        logger.info("Step 4/4: Refreshing Risk Adjustment summary")
        self.sf.execute(RISK_ADJUSTMENT_SUMMARY_SQL)
        rac_count = self.sf.query(
            "SELECT COUNT(*) AS cnt FROM ACCESS.RISK_ADJUSTMENT_SUMMARY"
        )[0]["CNT"]
        stats["risk_adjustment_members"] = rac_count

        elapsed = (datetime.now(timezone.utc) - run_start).total_seconds()
        stats["elapsed_seconds"] = round(elapsed, 1)

        logger.info("Claims ETL pipeline complete", extra=stats)
        return stats


# ── Entrypoint ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Medicare/Medicaid Claims ETL Pipeline")
    parser.add_argument("--lookback-days", type=int, default=LOOKBACK_DAYS)
    args = parser.parse_args()

    pipeline = ClaimsPipeline()
    result = pipeline.run(lookback_days=args.lookback_days)
    print(f"\nPipeline complete: {result}")
