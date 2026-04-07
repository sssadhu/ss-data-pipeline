"""
cortex_rag_pipeline.py
----------------------
Retrieval-Augmented Generation (RAG) pipeline using Snowflake Cortex.

Workflow:
  1. Chunk source documents (clinical notes, policy docs, claims summaries)
  2. Generate embeddings via Snowflake Cortex EMBED_TEXT_768
  3. Store vectors in a Snowflake VECTOR column
  4. At query time: embed question → vector similarity search → retrieve top-K chunks
  5. Pass retrieved context + question to Cortex COMPLETE (LLM inference)
  6. Return grounded, cited answer

Use cases:
  - Clinical coding assistance (ICD/CPT lookup from clinical notes)
  - Medicare policy Q&A
  - Risk adjustment HCC chart summarization

Author: Sudheer Sadhu
"""

import os
import textwrap
from dataclasses import dataclass
from typing import Any

from utils.snowflake_connector import SnowflakeConnector
from utils.logger import get_logger

logger = get_logger(__name__)

# ── Config ────────────────────────────────────────────────────────────────────

EMBED_MODEL    = os.getenv("CORTEX_EMBED_MODEL",    "e5-base-v2")
COMPLETE_MODEL = os.getenv("CORTEX_COMPLETE_MODEL", "mistral-large")
VECTOR_DIM     = 768
TOP_K          = int(os.getenv("RAG_TOP_K", 5))
CHUNK_SIZE     = int(os.getenv("RAG_CHUNK_SIZE", 512))
CHUNK_OVERLAP  = int(os.getenv("RAG_CHUNK_OVERLAP", 64))

VECTOR_TABLE  = os.getenv("RAG_VECTOR_TABLE",  "AI.DOCUMENT_EMBEDDINGS")
SOURCES_TABLE = os.getenv("RAG_SOURCES_TABLE", "AI.DOCUMENT_SOURCES")


# ── Data classes ──────────────────────────────────────────────────────────────

@dataclass
class Document:
    doc_id: str
    source: str          # e.g. "clinical_note", "cms_policy", "hcc_chart"
    content: str
    metadata: dict


@dataclass
class RAGResult:
    question: str
    answer: str
    sources: list[dict]
    model: str
    tokens_used: int | None = None


# ── Chunker ───────────────────────────────────────────────────────────────────

class TextChunker:
    """
    Splits documents into overlapping fixed-size chunks.
    Respects sentence boundaries where possible.
    """

    def __init__(self, chunk_size: int = CHUNK_SIZE, overlap: int = CHUNK_OVERLAP):
        self.chunk_size = chunk_size
        self.overlap = overlap

    def chunk(self, doc: Document) -> list[dict]:
        text = doc.content.strip()
        words = text.split()
        chunks = []
        start = 0

        while start < len(words):
            end = min(start + self.chunk_size, len(words))
            chunk_text = " ".join(words[start:end])
            chunks.append({
                "DOC_ID":       doc.doc_id,
                "CHUNK_INDEX":  len(chunks),
                "SOURCE":       doc.source,
                "CHUNK_TEXT":   chunk_text,
                "CHAR_COUNT":   len(chunk_text),
                "METADATA":     str(doc.metadata),
            })
            if end == len(words):
                break
            start = end - self.overlap  # overlap for context continuity

        logger.debug(
            "Document chunked",
            extra={"doc_id": doc.doc_id, "chunks": len(chunks)},
        )
        return chunks


# ── Embedding indexer ─────────────────────────────────────────────────────────

class CortexEmbeddingIndexer:
    """
    Generates Snowflake Cortex embeddings and stores them in a VECTOR column.
    Embedding is done inside Snowflake SQL — no external API calls needed.
    """

    def __init__(self, sf: SnowflakeConnector):
        self.sf = sf

    def ensure_tables(self) -> None:
        """Create vector store and source tables if they don't exist."""
        self.sf.execute(f"""
            CREATE TABLE IF NOT EXISTS {VECTOR_TABLE} (
                CHUNK_ID      VARCHAR        NOT NULL PRIMARY KEY,
                DOC_ID        VARCHAR        NOT NULL,
                CHUNK_INDEX   INT            NOT NULL,
                SOURCE        VARCHAR        NOT NULL,
                CHUNK_TEXT    TEXT           NOT NULL,
                CHAR_COUNT    INT,
                METADATA      VARIANT,
                EMBEDDING     VECTOR(FLOAT, {VECTOR_DIM}),
                INDEXED_AT    TIMESTAMP_TZ   DEFAULT CURRENT_TIMESTAMP()
            )
        """)
        logger.info("Vector store table ready", extra={"table": VECTOR_TABLE})

    def index_chunks(self, chunks: list[dict]) -> int:
        """
        Insert chunks into a staging table, then embed + merge into vector store
        using Snowflake Cortex EMBED_TEXT_768 — all inside Snowflake SQL.
        """
        if not chunks:
            return 0

        # Stage chunks (without embedding)
        stage_table = "AI.CHUNKS_STAGE"
        self.sf.execute(f"""
            CREATE TEMPORARY TABLE IF NOT EXISTS {stage_table} (
                CHUNK_ID    VARCHAR,
                DOC_ID      VARCHAR,
                CHUNK_INDEX INT,
                SOURCE      VARCHAR,
                CHUNK_TEXT  TEXT,
                CHAR_COUNT  INT,
                METADATA    VARCHAR
            )
        """)

        for chunk in chunks:
            chunk["CHUNK_ID"] = f"{chunk['DOC_ID']}__{chunk['CHUNK_INDEX']}"

        self.sf.bulk_insert(
            schema=stage_table.split(".")[0],
            table=stage_table.split(".")[1],
            records=chunks,
        )

        # Embed + upsert via Cortex — embedding happens inside Snowflake
        rows_affected = self.sf.execute(f"""
            MERGE INTO {VECTOR_TABLE} t
            USING (
                SELECT
                    CHUNK_ID,
                    DOC_ID,
                    CHUNK_INDEX,
                    SOURCE,
                    CHUNK_TEXT,
                    CHAR_COUNT,
                    PARSE_JSON(METADATA) AS METADATA,
                    SNOWFLAKE.CORTEX.EMBED_TEXT_{VECTOR_DIM}(
                        '{EMBED_MODEL}', CHUNK_TEXT
                    ) AS EMBEDDING
                FROM {stage_table}
            ) s ON t.CHUNK_ID = s.CHUNK_ID
            WHEN MATCHED THEN UPDATE SET
                CHUNK_TEXT = s.CHUNK_TEXT,
                EMBEDDING  = s.EMBEDDING,
                INDEXED_AT = CURRENT_TIMESTAMP()
            WHEN NOT MATCHED THEN INSERT (
                CHUNK_ID, DOC_ID, CHUNK_INDEX, SOURCE, CHUNK_TEXT,
                CHAR_COUNT, METADATA, EMBEDDING
            ) VALUES (
                s.CHUNK_ID, s.DOC_ID, s.CHUNK_INDEX, s.SOURCE, s.CHUNK_TEXT,
                s.CHAR_COUNT, s.METADATA, s.EMBEDDING
            )
        """)

        logger.info(
            "Chunks indexed into vector store",
            extra={"chunks": len(chunks), "rows_affected": rows_affected},
        )
        return rows_affected


# ── RAG Query Engine ──────────────────────────────────────────────────────────

class CortexRAGEngine:
    """
    Query engine for RAG: embeds question, retrieves relevant chunks,
    and generates a grounded answer using Snowflake Cortex COMPLETE.
    """

    SYSTEM_PROMPT = textwrap.dedent("""
        You are a knowledgeable healthcare data assistant specializing in
        Medicare, Medicaid, CMS policies, ICD/CPT coding, and risk adjustment.
        Answer the question using ONLY the provided context.
        If the context does not contain enough information, say so clearly.
        Cite the source document IDs when referencing specific information.
    """).strip()

    def __init__(self, sf: SnowflakeConnector):
        self.sf = sf

    def retrieve(self, question: str, source_filter: str | None = None) -> list[dict]:
        """Vector similarity search using Snowflake VECTOR_COSINE_SIMILARITY."""
        source_clause = f"AND SOURCE = '{source_filter}'" if source_filter else ""

        rows = self.sf.query(f"""
            WITH question_embedding AS (
                SELECT SNOWFLAKE.CORTEX.EMBED_TEXT_{VECTOR_DIM}(
                    '{EMBED_MODEL}', %(question)s
                ) AS emb
            )
            SELECT
                v.CHUNK_ID,
                v.DOC_ID,
                v.SOURCE,
                v.CHUNK_TEXT,
                v.METADATA,
                VECTOR_COSINE_SIMILARITY(v.EMBEDDING, q.emb) AS similarity_score
            FROM {VECTOR_TABLE} v
            CROSS JOIN question_embedding q
            WHERE 1=1 {source_clause}
            ORDER BY similarity_score DESC
            LIMIT {TOP_K}
        """, params={"question": question})

        logger.info(
            "Retrieved chunks for RAG",
            extra={"question_preview": question[:80], "chunks_retrieved": len(rows)},
        )
        return rows

    def generate(self, question: str, context_chunks: list[dict]) -> RAGResult:
        """Pass retrieved context to Cortex COMPLETE for answer generation."""
        context_text = "\n\n---\n\n".join(
            f"[Source: {c['DOC_ID']} | {c['SOURCE']}]\n{c['CHUNK_TEXT']}"
            for c in context_chunks
        )

        prompt = f"""Context:
{context_text}

Question: {question}

Answer:"""

        rows = self.sf.query(
            f"""
            SELECT SNOWFLAKE.CORTEX.COMPLETE(
                '{COMPLETE_MODEL}',
                [
                    {{'role': 'system', 'content': %(system)s}},
                    {{'role': 'user',   'content': %(prompt)s}}
                ],
                {{'temperature': 0.1, 'max_tokens': 1024}}
            ) AS response
            """,
            params={"system": self.SYSTEM_PROMPT, "prompt": prompt},
        )

        response_text = rows[0]["RESPONSE"] if rows else "No response generated."

        return RAGResult(
            question=question,
            answer=response_text,
            sources=[
                {"doc_id": c["DOC_ID"], "source": c["SOURCE"], "score": c["SIMILARITY_SCORE"]}
                for c in context_chunks
            ],
            model=COMPLETE_MODEL,
        )

    def ask(self, question: str, source_filter: str | None = None) -> RAGResult:
        """Full RAG pipeline: retrieve → generate."""
        chunks = self.retrieve(question, source_filter=source_filter)
        if not chunks:
            return RAGResult(
                question=question,
                answer="No relevant context found in the knowledge base.",
                sources=[],
                model=COMPLETE_MODEL,
            )
        return self.generate(question, chunks)


# ── Full pipeline ─────────────────────────────────────────────────────────────

class CortexRAGPipeline:
    """Orchestrates document ingestion and query for the RAG system."""

    def __init__(self, sf: SnowflakeConnector):
        self.chunker  = TextChunker()
        self.indexer  = CortexEmbeddingIndexer(sf)
        self.engine   = CortexRAGEngine(sf)
        self.indexer.ensure_tables()

    def ingest(self, documents: list[Document]) -> None:
        for doc in documents:
            chunks = self.chunker.chunk(doc)
            self.indexer.index_chunks(chunks)
            logger.info("Document ingested", extra={"doc_id": doc.doc_id, "source": doc.source})

    def query(self, question: str, source_filter: str | None = None) -> RAGResult:
        return self.engine.ask(question, source_filter=source_filter)


# ── Entrypoint ────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Snowflake Cortex RAG pipeline")
    parser.add_argument("--question", required=True, help="Question to ask the RAG system")
    parser.add_argument("--source", help="Filter by source type (e.g. cms_policy, hcc_chart)")
    args = parser.parse_args()

    with SnowflakeConnector() as sf:
        rag = CortexRAGPipeline(sf)
        result = rag.query(args.question, source_filter=args.source)

    print(f"\nQuestion: {result.question}")
    print(f"\nAnswer:\n{result.answer}")
    print(f"\nSources:")
    for s in result.sources:
        print(f"  - {s['doc_id']} ({s['source']}) score={s['score']:.4f}")
