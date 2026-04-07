"""
fhir_ingestion.py
-----------------
FHIR R4 API → Snowflake ingestion pipeline.

Pulls FHIR resources (Patient, Claim, Coverage, Observation, Condition)
from a FHIR-compliant API endpoint using paginated bundle requests.
Normalizes nested JSON into Snowflake-ready flat records and loads
incrementally using _lastUpdated watermarking.

Supports interoperability requirements for CMS data exchange and
Medicare/Medicaid member data pipelines.

Author: Sudheer Sadhu
"""

import os
import json
import time
from datetime import datetime, timezone, timedelta
from typing import Generator

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from utils.snowflake_connector import SnowflakeConnector
from utils.data_quality import DataQualityChecker
from utils.logger import get_logger

logger = get_logger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

FHIR_BASE_URL = os.environ["FHIR_BASE_URL"]           # e.g. https://fhir.example.com/r4
FHIR_CLIENT_ID = os.environ["FHIR_CLIENT_ID"]
FHIR_CLIENT_SECRET = os.environ["FHIR_CLIENT_SECRET"]
FHIR_TOKEN_URL = os.environ["FHIR_TOKEN_URL"]

PAGE_SIZE = int(os.getenv("FHIR_PAGE_SIZE", 100))
REQUEST_TIMEOUT = int(os.getenv("FHIR_REQUEST_TIMEOUT", 30))
WATERMARK_LOOKBACK_HOURS = int(os.getenv("WATERMARK_LOOKBACK_HOURS", 1))

# Resources to ingest and their target Snowflake tables
RESOURCE_CONFIG = {
    "Patient":     {"table": "FHIR_PATIENT_RAW",     "schema": "STAGING"},
    "Claim":       {"table": "FHIR_CLAIM_RAW",       "schema": "STAGING"},
    "Coverage":    {"table": "FHIR_COVERAGE_RAW",    "schema": "STAGING"},
    "Condition":   {"table": "FHIR_CONDITION_RAW",   "schema": "STAGING"},
    "Observation": {"table": "FHIR_OBSERVATION_RAW", "schema": "STAGING"},
}


# ── HTTP Session with retry ───────────────────────────────────────────────────

def build_session() -> requests.Session:
    session = requests.Session()
    retry = Retry(
        total=4,
        backoff_factor=1.5,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET", "POST"],
    )
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("https://", adapter)
    return session


# ── Auth ─────────────────────────────────────────────────────────────────────

class FHIRAuthManager:
    """Manages OAuth2 client credentials token lifecycle."""

    def __init__(self, session: requests.Session):
        self._session = session
        self._token: str | None = None
        self._expires_at: float = 0.0

    def get_token(self) -> str:
        if time.time() < self._expires_at - 30:
            return self._token  # type: ignore

        resp = self._session.post(
            FHIR_TOKEN_URL,
            data={
                "grant_type": "client_credentials",
                "client_id": FHIR_CLIENT_ID,
                "client_secret": FHIR_CLIENT_SECRET,
            },
            timeout=REQUEST_TIMEOUT,
        )
        resp.raise_for_status()
        data = resp.json()
        self._token = data["access_token"]
        self._expires_at = time.time() + data.get("expires_in", 3600)
        logger.info("FHIR access token refreshed")
        return self._token


# ── FHIR Client ───────────────────────────────────────────────────────────────

class FHIRClient:
    """Fetches paginated FHIR resource bundles."""

    def __init__(self):
        self.session = build_session()
        self.auth = FHIRAuthManager(self.session)

    def fetch_resources(
        self, resource_type: str, last_updated_since: str
    ) -> Generator[dict, None, None]:
        """
        Yields individual FHIR resources using _lastUpdated for incremental pulls.
        Handles next-page links automatically.
        """
        url = f"{FHIR_BASE_URL}/{resource_type}"
        params = {
            "_lastUpdated": f"gt{last_updated_since}",
            "_count": PAGE_SIZE,
            "_format": "json",
        }
        page = 1

        while url:
            headers = {"Authorization": f"Bearer {self.auth.get_token()}"}
            resp = self.session.get(url, headers=headers, params=params, timeout=REQUEST_TIMEOUT)
            resp.raise_for_status()
            bundle = resp.json()

            if bundle.get("resourceType") != "Bundle":
                logger.warning("Unexpected response type", extra={"type": bundle.get("resourceType")})
                break

            entries = bundle.get("entry", [])
            logger.info(
                "Fetched FHIR bundle page",
                extra={"resource": resource_type, "page": page, "entries": len(entries)},
            )

            for entry in entries:
                resource = entry.get("resource", {})
                if resource:
                    yield resource

            # Follow next page link
            url = None
            params = {}
            for link in bundle.get("link", []):
                if link.get("relation") == "next":
                    url = link["url"]
                    page += 1
                    break


# ── Normalizer ────────────────────────────────────────────────────────────────

class FHIRNormalizer:
    """Flattens FHIR JSON resources into Snowflake-ready row dicts."""

    def normalize(self, resource_type: str, resource: dict) -> dict:
        base = {
            "FHIR_ID":           resource.get("id"),
            "RESOURCE_TYPE":     resource_type,
            "RAW_JSON":          json.dumps(resource),
            "LAST_UPDATED":      resource.get("meta", {}).get("lastUpdated"),
            "VERSION_ID":        resource.get("meta", {}).get("versionId"),
            "INGESTED_AT":       datetime.now(timezone.utc).isoformat(),
        }

        # Resource-specific flattening
        if resource_type == "Patient":
            base.update(self._flatten_patient(resource))
        elif resource_type == "Claim":
            base.update(self._flatten_claim(resource))
        elif resource_type == "Condition":
            base.update(self._flatten_condition(resource))

        return base

    def _flatten_patient(self, r: dict) -> dict:
        name = r.get("name", [{}])[0]
        return {
            "FAMILY_NAME":  name.get("family"),
            "GIVEN_NAME":   " ".join(name.get("given", [])),
            "BIRTH_DATE":   r.get("birthDate"),
            "GENDER":       r.get("gender"),
            "MBI":          self._extract_identifier(r, "http://hl7.org/fhir/sid/us-mbi"),
            "ACTIVE":       r.get("active"),
        }

    def _flatten_claim(self, r: dict) -> dict:
        return {
            "CLAIM_STATUS":   r.get("status"),
            "CLAIM_USE":      r.get("use"),
            "CLAIM_TYPE":     r.get("type", {}).get("coding", [{}])[0].get("code"),
            "PATIENT_REF":    r.get("patient", {}).get("reference"),
            "BILLABLE_START": r.get("billablePeriod", {}).get("start"),
            "BILLABLE_END":   r.get("billablePeriod", {}).get("end"),
            "TOTAL_VALUE":    r.get("total", {}).get("value"),
            "TOTAL_CURRENCY": r.get("total", {}).get("currency"),
        }

    def _flatten_condition(self, r: dict) -> dict:
        coding = r.get("code", {}).get("coding", [{}])[0]
        return {
            "ICD_CODE":        coding.get("code"),
            "ICD_DISPLAY":     coding.get("display"),
            "ICD_SYSTEM":      coding.get("system"),
            "CLINICAL_STATUS": r.get("clinicalStatus", {}).get("coding", [{}])[0].get("code"),
            "ONSET_DATE":      r.get("onsetDateTime"),
            "SUBJECT_REF":     r.get("subject", {}).get("reference"),
        }

    def _extract_identifier(self, resource: dict, system: str) -> str | None:
        for ident in resource.get("identifier", []):
            if ident.get("system") == system:
                return ident.get("value")
        return None


# ── Pipeline ──────────────────────────────────────────────────────────────────

class FHIRIngestionPipeline:

    def __init__(self):
        self.client = FHIRClient()
        self.normalizer = FHIRNormalizer()
        self.sf = SnowflakeConnector()
        self.dq = DataQualityChecker()

    def get_watermark(self, resource_type: str) -> str:
        """Pull last successful watermark from Snowflake audit table."""
        result = self.sf.query(
            """
            SELECT MAX(LAST_UPDATED_TS)
            FROM PIPELINE_AUDIT.FHIR_WATERMARKS
            WHERE RESOURCE_TYPE = %(resource_type)s
            """,
            params={"resource_type": resource_type},
        )
        if result and result[0][0]:
            return result[0][0].isoformat()
        # Default: look back N hours on first run
        return (datetime.now(timezone.utc) - timedelta(hours=WATERMARK_LOOKBACK_HOURS)).isoformat()

    def update_watermark(self, resource_type: str, new_watermark: str) -> None:
        self.sf.execute(
            """
            MERGE INTO PIPELINE_AUDIT.FHIR_WATERMARKS t
            USING (SELECT %(resource_type)s AS RESOURCE_TYPE, %(watermark)s::TIMESTAMP_TZ AS LAST_UPDATED_TS) s
              ON t.RESOURCE_TYPE = s.RESOURCE_TYPE
            WHEN MATCHED THEN UPDATE SET LAST_UPDATED_TS = s.LAST_UPDATED_TS
            WHEN NOT MATCHED THEN INSERT (RESOURCE_TYPE, LAST_UPDATED_TS) VALUES (s.RESOURCE_TYPE, s.LAST_UPDATED_TS)
            """,
            params={"resource_type": resource_type, "watermark": new_watermark},
        )

    def run(self, resource_types: list[str] | None = None) -> None:
        targets = resource_types or list(RESOURCE_CONFIG.keys())

        for resource_type in targets:
            cfg = RESOURCE_CONFIG[resource_type]
            watermark = self.get_watermark(resource_type)
            logger.info("Starting FHIR ingestion", extra={"resource": resource_type, "since": watermark})

            batch, total = [], 0
            run_ts = datetime.now(timezone.utc).isoformat()

            for resource in self.client.fetch_resources(resource_type, watermark):
                row = self.normalizer.normalize(resource_type, resource)
                batch.append(row)

                if len(batch) >= 500:
                    self.sf.bulk_insert(cfg["schema"], cfg["table"], batch)
                    total += len(batch)
                    batch = []

            if batch:
                self.sf.bulk_insert(cfg["schema"], cfg["table"], batch)
                total += len(batch)

            self.update_watermark(resource_type, run_ts)
            logger.info(
                "FHIR ingestion complete",
                extra={"resource": resource_type, "rows_loaded": total},
            )


# ── Entrypoint ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="FHIR R4 → Snowflake ingestion pipeline")
    parser.add_argument(
        "--resources",
        nargs="*",
        choices=list(RESOURCE_CONFIG.keys()),
        help="FHIR resource types to ingest (default: all)",
    )
    args = parser.parse_args()

    FHIRIngestionPipeline().run(resource_types=args.resources)
