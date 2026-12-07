"""SQLite WAL repository for batch tests and append-only closure compilation versions."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

from ..core.harbor_wal import HarborWalStore
from ..shorepower_tombstone.contracts import TombstoneSnapshot
from .contracts import EFFECTIVE_VERSION_EVENT_KINDS, BatchScoreBundle, BatchTestRecord


class BatchTestStore:
    """Persistence for batch lifecycle rows and immutable closure version records."""

    def __init__(self, store: HarborWalStore) -> None:
        self._store = store
        self._init_schema()

    @property
    def store(self) -> HarborWalStore:
        return self._store

    def _init_schema(self) -> None:
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS harbor_batch_tests (
                        batch_id TEXT PRIMARY KEY,
                        ship_group_id TEXT NOT NULL,
                        generation_id INTEGER NOT NULL,
                        config_hash TEXT NOT NULL,
                        segment_digest TEXT NOT NULL,
                        tombstone_digest TEXT NOT NULL,
                        version_digest TEXT NOT NULL,
                        k INTEGER NOT NULL,
                        status TEXT NOT NULL,
                        queries_json TEXT NOT NULL DEFAULT '[]',
                        score_digest TEXT,
                        scores_json TEXT,
                        macro_ndcg REAL,
                        macro_mrr REAL,
                        macro_recall REAL,
                        query_count INTEGER NOT NULL DEFAULT 0,
                        valid_query_count INTEGER NOT NULL DEFAULT 0,
                        empty_relevant_count INTEGER NOT NULL DEFAULT 0,
                        tombstoned_empty_count INTEGER NOT NULL DEFAULT 0,
                        receipt_id TEXT,
                        ledger_receipt_id TEXT,
                        ledger_digest TEXT,
                        receipt_digest TEXT,
                        operator_id TEXT NOT NULL DEFAULT 'batch_test_duty',
                        created_at REAL NOT NULL,
                        updated_at REAL NOT NULL,
                        signed_at REAL
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS harbor_closure_versions (
                        closure_version INTEGER PRIMARY KEY AUTOINCREMENT,
                        compile_id TEXT UNIQUE NOT NULL,
                        base_closure_version INTEGER,
                        bound_generation_id INTEGER,
                        tombstone_digest TEXT NOT NULL,
                        snapshot_json TEXT NOT NULL,
                        notice_count INTEGER NOT NULL,
                        overlap_conflict_count INTEGER NOT NULL,
                        created_at REAL NOT NULL
                    );
                    """
                )
                # Database-level append-only enforcement: compiled closure versions of a
                # published berth version can never be updated or deleted in place.
                conn.execute(
                    """
                    CREATE TRIGGER IF NOT EXISTS trg_closure_versions_no_update
                    BEFORE UPDATE ON harbor_closure_versions
                    BEGIN
                        SELECT RAISE(ABORT, 'CLOSURE_VERSION_IMMUTABLE: closure versions are append-only');
                    END;
                    """
                )
                conn.execute(
                    """
                    CREATE TRIGGER IF NOT EXISTS trg_closure_versions_no_delete
                    BEFORE DELETE ON harbor_closure_versions
                    BEGIN
                        SELECT RAISE(ABORT, 'CLOSURE_VERSION_IMMUTABLE: closure versions are append-only');
                    END;
                    """
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    # ------------------------------------------------------------------ batches

    def insert_batch(self, record: BatchTestRecord) -> None:
        now = record.created_at or time.time()
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT INTO harbor_batch_tests
                    (batch_id, ship_group_id, generation_id, config_hash, segment_digest,
                     tombstone_digest, version_digest, k, status, queries_json,
                     score_digest, scores_json, macro_ndcg, macro_mrr, macro_recall,
                     query_count, valid_query_count, empty_relevant_count, tombstoned_empty_count,
                     receipt_id, ledger_receipt_id, ledger_digest, receipt_digest,
                     operator_id, created_at, updated_at, signed_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        record.batch_id,
                        record.ship_group_id,
                        record.generation_id,
                        record.config_hash,
                        record.segment_digest,
                        record.tombstone_digest,
                        record.version_digest,
                        record.k,
                        record.status,
                        json.dumps(list(record.queries), sort_keys=True, ensure_ascii=False),
                        record.score_digest,
                        json.dumps(record.bundle.to_dict(), sort_keys=True, ensure_ascii=False)
                        if record.bundle is not None
                        else None,
                        record.bundle.macro_ndcg if record.bundle else None,
                        record.bundle.macro_mrr if record.bundle else None,
                        record.bundle.macro_recall if record.bundle else None,
                        record.bundle.query_count if record.bundle else 0,
                        record.bundle.valid_query_count if record.bundle else 0,
                        record.bundle.empty_relevant_count if record.bundle else 0,
                        record.bundle.tombstoned_empty_count if record.bundle else 0,
                        record.receipt_id,
                        record.ledger_receipt_id,
                        record.ledger_digest,
                        record.receipt_digest,
                        record.operator_id,
                        now,
                        record.updated_at or now,
                        record.signed_at,
                    ),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def update_scores(self, batch_id: str, bundle: BatchScoreBundle, status: str = "SCORED") -> int:
        now = time.time()
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = conn.execute(
                    """
                    UPDATE harbor_batch_tests
                    SET status = ?, score_digest = ?, scores_json = ?, macro_ndcg = ?,
                        macro_mrr = ?, macro_recall = ?, query_count = ?, valid_query_count = ?,
                        empty_relevant_count = ?, tombstoned_empty_count = ?, updated_at = ?
                    WHERE batch_id = ? AND status != 'SIGNED';
                    """,
                    (
                        status,
                        bundle.score_digest,
                        json.dumps(bundle.to_dict(), sort_keys=True, ensure_ascii=False),
                        bundle.macro_ndcg,
                        bundle.macro_mrr,
                        bundle.macro_recall,
                        bundle.query_count,
                        bundle.valid_query_count,
                        bundle.empty_relevant_count,
                        bundle.tombstoned_empty_count,
                        now,
                        batch_id,
                    ),
                )
                conn.execute("COMMIT;")
                return int(cur.rowcount)
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def claim_signed(
        self,
        batch_id: str,
        *,
        receipt_id: str,
        ledger_receipt_id: str,
        ledger_digest: str,
        receipt_digest: str,
        signed_at: float,
    ) -> int:
        """Atomically transition SCORED -> SIGNED with receipt references (CAS on status)."""
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = conn.execute(
                    """
                    UPDATE harbor_batch_tests
                    SET status = 'SIGNED', receipt_id = ?, ledger_receipt_id = ?,
                        ledger_digest = ?, receipt_digest = ?, signed_at = ?, updated_at = ?
                    WHERE batch_id = ? AND status = 'SCORED';
                    """,
                    (
                        receipt_id,
                        ledger_receipt_id,
                        ledger_digest,
                        receipt_digest,
                        signed_at,
                        signed_at,
                        batch_id,
                    ),
                )
                conn.execute("COMMIT;")
                return int(cur.rowcount)
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def get_batch_row(self, batch_id: str) -> dict[str, Any] | None:
        with self._store.connect() as conn:
            row = conn.execute(
                "SELECT * FROM harbor_batch_tests WHERE batch_id = ?;",
                (batch_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def list_batch_rows(self) -> list[dict[str, Any]]:
        with self._store.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM harbor_batch_tests ORDER BY rowid ASC;"
            ).fetchall()
        return [dict(r) for r in rows]

    @staticmethod
    def row_to_record(row: dict[str, Any]) -> BatchTestRecord:
        queries = tuple(json.loads(row.get("queries_json") or "[]"))
        bundle: BatchScoreBundle | None = None
        if row.get("scores_json"):
            doc = json.loads(str(row["scores_json"]))
            bundle = BatchScoreBundle(
                batch_id=doc["batch_id"],
                ship_group_id=doc["ship_group_id"],
                generation_id=int(doc["generation_id"]),
                config_hash=str(doc["config_hash"]),
                segment_digest=str(doc["segment_digest"]),
                tombstone_digest=str(doc["tombstone_digest"]),
                version_digest=str(doc["version_digest"]),
                k=int(doc["k"]),
                query_count=int(doc["query_count"]),
                valid_query_count=int(doc["valid_query_count"]),
                empty_relevant_count=int(doc["empty_relevant_count"]),
                tombstoned_empty_count=int(doc["tombstoned_empty_count"]),
                macro_ndcg=float(doc["macro_ndcg"]),
                macro_mrr=float(doc["macro_mrr"]),
                macro_recall=float(doc["macro_recall"]),
                rows=tuple(dict(r) for r in doc.get("rows", [])),
                score_digest=str(doc["score_digest"]),
            )
        return BatchTestRecord(
            batch_id=str(row["batch_id"]),
            ship_group_id=str(row["ship_group_id"]),
            generation_id=int(row["generation_id"]),
            config_hash=str(row["config_hash"]),
            segment_digest=str(row["segment_digest"]),
            tombstone_digest=str(row["tombstone_digest"]),
            version_digest=str(row["version_digest"]),
            k=int(row["k"]),
            status=str(row["status"]),
            queries=queries,
            score_digest=str(row["score_digest"]) if row.get("score_digest") else None,
            bundle=bundle,
            receipt_id=str(row["receipt_id"]) if row.get("receipt_id") else None,
            ledger_receipt_id=str(row["ledger_receipt_id"]) if row.get("ledger_receipt_id") else None,
            ledger_digest=str(row["ledger_digest"]) if row.get("ledger_digest") else None,
            receipt_digest=str(row["receipt_digest"]) if row.get("receipt_digest") else None,
            operator_id=str(row.get("operator_id", "batch_test_duty")),
            created_at=float(row["created_at"]),
            updated_at=float(row["updated_at"]),
            signed_at=float(row["signed_at"]) if row.get("signed_at") is not None else None,
        )

    # ----------------------------------------------------------- closure versions

    def next_closure_version(self) -> int:
        with self._store.connect() as conn:
            row = conn.execute(
                "SELECT COALESCE(MAX(closure_version), 0) AS max_v FROM harbor_closure_versions;"
            ).fetchone()
        return int(row["max_v"]) + 1

    def insert_closure_version(
        self,
        *,
        closure_version: int,
        compile_id: str,
        base_closure_version: int | None,
        bound_generation_id: int | None,
        snapshot: TombstoneSnapshot,
        created_at: float,
    ) -> int:
        encoded = json.dumps(snapshot.to_dict(), sort_keys=True, ensure_ascii=False)
        with self._store.connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    INSERT INTO harbor_closure_versions
                    (closure_version, compile_id, base_closure_version, bound_generation_id,
                     tombstone_digest, snapshot_json, notice_count, overlap_conflict_count, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        closure_version,
                        compile_id,
                        base_closure_version,
                        bound_generation_id,
                        snapshot.tombstone_digest,
                        encoded,
                        sum(len(v) for v in snapshot.notices_by_berth.values()),
                        len(snapshot.overlap_conflicts),
                        created_at,
                    ),
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise
        return closure_version

    def get_closure_version_row(self, closure_version: int) -> dict[str, Any] | None:
        with self._store.connect() as conn:
            row = conn.execute(
                "SELECT * FROM harbor_closure_versions WHERE closure_version = ?;",
                (int(closure_version),),
            ).fetchone()
        return dict(row) if row is not None else None

    def get_latest_closure_version_row(self) -> dict[str, Any] | None:
        with self._store.connect() as conn:
            row = conn.execute(
                "SELECT * FROM harbor_closure_versions ORDER BY closure_version DESC LIMIT 1;"
            ).fetchone()
        return dict(row) if row is not None else None

    def list_closure_version_rows(self) -> list[dict[str, Any]]:
        with self._store.connect() as conn:
            rows = conn.execute(
                "SELECT * FROM harbor_closure_versions ORDER BY closure_version ASC;"
            ).fetchall()
        return [dict(r) for r in rows]

    @staticmethod
    def row_to_closure_record(row: dict[str, Any]) -> dict[str, Any]:
        snapshot = TombstoneSnapshot.from_dict(json.loads(str(row["snapshot_json"])))
        return {
            "closure_version": int(row["closure_version"]),
            "compile_id": str(row["compile_id"]),
            "base_closure_version": (
                int(row["base_closure_version"]) if row.get("base_closure_version") is not None else None
            ),
            "bound_generation_id": (
                int(row["bound_generation_id"]) if row.get("bound_generation_id") is not None else None
            ),
            "tombstone_digest": str(row["tombstone_digest"]),
            "snapshot": snapshot,
            "notice_count": int(row["notice_count"]),
            "overlap_conflict_count": int(row["overlap_conflict_count"]),
            "created_at": float(row["created_at"]),
        }

    # ------------------------------------------------------------- ledger lookup

    def get_journal_entry_row(self, receipt_id: str) -> dict[str, Any] | None:
        with self._store.connect() as conn:
            row = conn.execute(
                """
                SELECT receipt_id, generation_id, event_kind, reason_code,
                       payload_json, digest, created_at
                FROM harbor_journal_entries WHERE receipt_id = ?;
                """,
                (receipt_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def list_effective_version_entries(self) -> list[dict[str, Any]]:
        placeholders = ",".join("?" for _ in EFFECTIVE_VERSION_EVENT_KINDS)
        with self._store.connect() as conn:
            rows = conn.execute(
                f"""
                SELECT receipt_id, generation_id, event_kind, reason_code,
                       payload_json, digest, created_at
                FROM harbor_journal_entries
                WHERE event_kind IN ({placeholders})
                ORDER BY seq_id ASC;
                """,
                EFFECTIVE_VERSION_EVENT_KINDS,
            ).fetchall()
        return [dict(r) for r in rows]
