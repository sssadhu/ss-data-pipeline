"""
test_pipelines.py
-----------------
Unit tests for pipeline components using pytest and unittest.mock.
No live Snowflake or Kafka connections required.

Run: pytest tests/ -v

Author: Sudheer Sadhu
"""

import json
import pytest
from unittest.mock import MagicMock, patch, call
from datetime import datetime, timezone

# ── Import modules under test ─────────────────────────────────────────────────

import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from utils.data_quality import DataQualityChecker, CheckStatus, DataQualityError
from pipelines.fhir_ingestion import FHIRNormalizer, TextChunker  # reused in RAG
from pipelines.cortex_rag_pipeline import TextChunker, Document


# ── DataQualityChecker tests ──────────────────────────────────────────────────

class TestDataQualityChecker:

    def setup_method(self):
        self.dq = DataQualityChecker(raise_on_fail=False)

    def test_row_count_pass_exact(self):
        result = self.dq.check_row_count(expected=1000, actual=1000, table="TEST.TABLE")
        assert result.status == CheckStatus.PASS

    def test_row_count_pass_within_tolerance(self):
        result = self.dq.check_row_count(expected=1000, actual=995, table="TEST.TABLE", tolerance_pct=0.01)
        assert result.status == CheckStatus.PASS

    def test_row_count_warn_below_tolerance(self):
        result = self.dq.check_row_count(expected=1000, actual=980, table="TEST.TABLE", tolerance_pct=0.01)
        assert result.status == CheckStatus.WARN

    def test_row_count_fail_zero_actual(self):
        result = self.dq.check_row_count(expected=500, actual=0, table="TEST.TABLE")
        assert result.status == CheckStatus.FAIL

    def test_row_count_zero_both(self):
        result = self.dq.check_row_count(expected=0, actual=0, table="TEST.TABLE")
        assert result.status == CheckStatus.PASS

    def test_raises_on_fail_when_configured(self):
        dq = DataQualityChecker(raise_on_fail=True)
        with pytest.raises(DataQualityError):
            dq.check_row_count(expected=100, actual=0, table="TEST.TABLE")

    def test_summary_counts(self):
        self.dq.check_row_count(expected=100, actual=100, table="A")
        self.dq.check_row_count(expected=100, actual=0,   table="B")
        self.dq.check_row_count(expected=100, actual=95,  table="C", tolerance_pct=0.01)
        summary = self.dq.summary()
        assert summary["total"]  == 3
        assert summary["passed"] == 1
        assert summary["failed"] == 1
        assert summary["warned"] == 1

    def test_failed_checks_returns_only_failures(self):
        self.dq.check_row_count(expected=100, actual=100, table="A")
        self.dq.check_row_count(expected=100, actual=0,   table="B")
        failures = self.dq.failed_checks()
        assert len(failures) == 1
        assert failures[0].table == "B"

    def test_result_to_dict(self):
        result = self.dq.check_row_count(expected=100, actual=100, table="TEST.X")
        d = result.to_dict()
        assert "check_name" in d
        assert "status" in d
        assert d["status"] == "PASS"


# ── FHIR Normalizer tests ─────────────────────────────────────────────────────

class TestFHIRNormalizer:

    def setup_method(self):
        self.norm = FHIRNormalizer()

    def _patient(self, **overrides):
        base = {
            "id": "patient-001",
            "resourceType": "Patient",
            "meta": {"lastUpdated": "2024-01-15T10:00:00Z", "versionId": "1"},
            "name": [{"family": "Smith", "given": ["John", "A"]}],
            "birthDate": "1965-04-22",
            "gender": "male",
            "active": True,
            "identifier": [
                {"system": "http://hl7.org/fhir/sid/us-mbi", "value": "1EG4-TE5-MK72"}
            ],
        }
        base.update(overrides)
        return base

    def test_patient_base_fields(self):
        row = self.norm.normalize("Patient", self._patient())
        assert row["FHIR_ID"] == "patient-001"
        assert row["RESOURCE_TYPE"] == "Patient"
        assert row["LAST_UPDATED"] == "2024-01-15T10:00:00Z"

    def test_patient_name_flattening(self):
        row = self.norm.normalize("Patient", self._patient())
        assert row["FAMILY_NAME"] == "Smith"
        assert row["GIVEN_NAME"] == "John A"

    def test_patient_mbi_extraction(self):
        row = self.norm.normalize("Patient", self._patient())
        assert row["MBI"] == "1EG4-TE5-MK72"

    def test_patient_missing_mbi_returns_none(self):
        p = self._patient()
        p["identifier"] = []
        row = self.norm.normalize("Patient", p)
        assert row["MBI"] is None

    def test_claim_flattening(self):
        claim = {
            "id": "claim-001",
            "resourceType": "Claim",
            "meta": {"lastUpdated": "2024-02-01T08:00:00Z", "versionId": "2"},
            "status": "active",
            "use": "claim",
            "type": {"coding": [{"code": "professional"}]},
            "patient": {"reference": "Patient/patient-001"},
            "billablePeriod": {"start": "2024-01-01", "end": "2024-01-31"},
            "total": {"value": 1250.00, "currency": "USD"},
        }
        row = self.norm.normalize("Claim", claim)
        assert row["CLAIM_STATUS"] == "active"
        assert row["CLAIM_TYPE"] == "professional"
        assert row["TOTAL_VALUE"] == 1250.00
        assert row["PATIENT_REF"] == "Patient/patient-001"

    def test_raw_json_stored(self):
        row = self.norm.normalize("Patient", self._patient())
        parsed = json.loads(row["RAW_JSON"])
        assert parsed["id"] == "patient-001"

    def test_ingested_at_is_set(self):
        row = self.norm.normalize("Patient", self._patient())
        assert "INGESTED_AT" in row
        assert row["INGESTED_AT"] is not None


# ── TextChunker tests ─────────────────────────────────────────────────────────

class TestTextChunker:

    def _doc(self, content: str) -> Document:
        return Document(doc_id="doc-001", source="test", content=content, metadata={})

    def test_short_doc_single_chunk(self):
        chunker = TextChunker(chunk_size=100, overlap=10)
        chunks = chunker.chunk(self._doc("This is a short document."))
        assert len(chunks) == 1
        assert chunks[0]["CHUNK_INDEX"] == 0
        assert chunks[0]["DOC_ID"] == "doc-001"

    def test_long_doc_multiple_chunks(self):
        chunker = TextChunker(chunk_size=5, overlap=1)
        words = " ".join([f"word{i}" for i in range(20)])
        chunks = chunker.chunk(self._doc(words))
        assert len(chunks) > 1

    def test_chunks_have_required_fields(self):
        chunker = TextChunker(chunk_size=50, overlap=5)
        chunks = chunker.chunk(self._doc("hello world " * 30))
        for chunk in chunks:
            assert "DOC_ID" in chunk
            assert "CHUNK_INDEX" in chunk
            assert "CHUNK_TEXT" in chunk
            assert "SOURCE" in chunk
            assert "CHAR_COUNT" in chunk

    def test_overlap_creates_continuity(self):
        chunker = TextChunker(chunk_size=5, overlap=2)
        words = " ".join([f"w{i}" for i in range(15)])
        chunks = chunker.chunk(self._doc(words))
        # With overlap, word from end of chunk N should appear in start of chunk N+1
        if len(chunks) >= 2:
            chunk0_words = set(chunks[0]["CHUNK_TEXT"].split())
            chunk1_words = set(chunks[1]["CHUNK_TEXT"].split())
            assert len(chunk0_words & chunk1_words) > 0

    def test_empty_doc(self):
        chunker = TextChunker(chunk_size=100, overlap=10)
        chunks = chunker.chunk(self._doc(""))
        assert chunks == []


# ── Kafka pipeline (mocked) ───────────────────────────────────────────────────

class TestKafkaPipelineMocked:

    @patch("pipelines.kafka_consumer.SnowflakeConnector")
    @patch("pipelines.kafka_consumer.Consumer")
    def test_deserialization_valid_json(self, mock_consumer_cls, mock_sf_cls):
        from pipelines.kafka_consumer import KafkaSnowflakePipeline

        pipeline = KafkaSnowflakePipeline("test-topic", "TEST_TABLE")
        msg = MagicMock()
        msg.value.return_value = json.dumps({
            "id": "evt-001",
            "event_type": "claim_submitted",
            "timestamp": "2024-01-15T10:00:00Z",
        }).encode("utf-8")
        msg.offset.return_value = 42
        msg.partition.return_value = 0

        record = pipeline._deserialize(msg)
        assert record is not None
        assert record["id"] == "evt-001"
        assert record["_kafka_offset"] == 42

    @patch("pipelines.kafka_consumer.SnowflakeConnector")
    @patch("pipelines.kafka_consumer.Consumer")
    def test_deserialization_invalid_json_returns_none(self, mock_consumer_cls, mock_sf_cls):
        from pipelines.kafka_consumer import KafkaSnowflakePipeline

        pipeline = KafkaSnowflakePipeline("test-topic", "TEST_TABLE")
        msg = MagicMock()
        msg.value.return_value = b"not-valid-json{{{"

        record = pipeline._deserialize(msg)
        assert record is None

    @patch("pipelines.kafka_consumer.SnowflakeConnector")
    @patch("pipelines.kafka_consumer.Consumer")
    def test_validation_passes_with_required_keys(self, mock_consumer_cls, mock_sf_cls):
        from pipelines.kafka_consumer import KafkaSnowflakePipeline

        pipeline = KafkaSnowflakePipeline("test-topic", "TEST_TABLE")
        record = {"id": "1", "event_type": "test", "timestamp": "2024-01-01"}
        assert pipeline._validate(record) is True

    @patch("pipelines.kafka_consumer.SnowflakeConnector")
    @patch("pipelines.kafka_consumer.Consumer")
    def test_validation_fails_missing_key(self, mock_consumer_cls, mock_sf_cls):
        from pipelines.kafka_consumer import KafkaSnowflakePipeline

        pipeline = KafkaSnowflakePipeline("test-topic", "TEST_TABLE")
        record = {"id": "1", "event_type": "test"}   # missing timestamp
        assert pipeline._validate(record) is False
