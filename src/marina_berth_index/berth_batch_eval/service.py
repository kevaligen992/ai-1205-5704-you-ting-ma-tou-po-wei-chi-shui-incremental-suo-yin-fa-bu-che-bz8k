"""Public facade for M8 berth batch evaluation, signed receipts, closure impact, and tripartite reconciliation."""

from __future__ import annotations

import json
import time
import uuid
from pathlib import Path
from typing import Any, Iterable

from ..berth_query_planner.service import BerthQueryPlannerService
from ..core.harbor_wal import (
    HarborWalStore,
    MarinaIndexError,
    ReasonCode,
    atomic_write_json,
    compute_digest,
    load_harbor_policy,
)
from ..draft_inverted_seg.service import DraftInvertedSegService
from ..harbor_atomic_switch.service import HarborAtomicSwitchService
from ..marina_gen_journal.service import MarinaGenJournalService
from ..shorepower_tombstone import compile_tombstone_snapshot
from ..shorepower_tombstone.contracts import DredgeClosureNotice
from ..shorepower_tombstone.service import ShorepowerTombstoneService
from .batch_store import BatchTestStore
from .closure_registry import ClosureVersionRegistry
from .contracts import (
    PUBLISHED_GENERATION_STATUSES,
    BatchTestReceipt,
    BatchTestRecord,
    ReceiptVerification,
    SigningDecision,
    VersionTripartiteReport,
    build_score_digest,
    build_version_digest,
    _canonical_score_row,
)
from .impact import compute_closure_impact
from .runner import score_ship_group
from .version_reconcile import VersionTripartiteReconciler


class BerthBatchEvalService:
    """Orchestrate pinned-version batch tests and reconciliation-capable signed receipts."""

    def __init__(
        self,
        store: HarborWalStore,
        *,
        planner: BerthQueryPlannerService | None = None,
        segment_service: DraftInvertedSegService | None = None,
        tombstone_service: ShorepowerTombstoneService | None = None,
        switch_service: HarborAtomicSwitchService | None = None,
        journal_service: MarinaGenJournalService | None = None,
        policy: dict[str, Any] | None = None,
        config_hash: str | None = None,
        policy_path: str | Path | None = None,
        view_dir: str | Path | None = None,
        require_published_generation: bool = True,
        operator_id: str = "batch_test_duty",
    ) -> None:
        self._store = store
        self._view_dir = Path(view_dir) if view_dir is not None else store.db_path.parent
        if policy is None or config_hash is None:
            loaded_policy, loaded_hash = load_harbor_policy(policy_path)
            policy = policy or loaded_policy
            config_hash = config_hash or loaded_hash
        self._policy = dict(policy)
        self._config_hash = str(config_hash)
        self._segment_service = segment_service or DraftInvertedSegService(store)
        self._tombstone_service = tombstone_service or ShorepowerTombstoneService(store)
        self._switch_service = switch_service or HarborAtomicSwitchService(
            store, view_dir=self._view_dir
        )
        self._journal_service = journal_service or MarinaGenJournalService(
            store, export_dir=self._view_dir
        )
        self._planner = planner or BerthQueryPlannerService(
            segment_service=self._segment_service,
            tombstone_service=self._tombstone_service,
            switch_service=self._switch_service,
            policy=self._policy,
            config_hash=self._config_hash,
        )
        self._repo = BatchTestStore(store)
        self._closure_registry = ClosureVersionRegistry(store, self._repo)
        self._require_published = bool(require_published_generation)
        self._default_operator = operator_id

    # ----------------------------------------------------------- version pinning

    @property
    def repo(self) -> BatchTestStore:
        return self._repo

    @property
    def closure_registry(self) -> ClosureVersionRegistry:
        return self._closure_registry

    def _resolve_generation_id(self, generation_id: int | None) -> int:
        if generation_id is not None:
            return int(generation_id)
        ptr = self._switch_service.current_pointer()
        if ptr.active_generation_id <= 0:
            raise MarinaIndexError(
                ReasonCode.BATCH_VERSION_PIN_MISMATCH,
                "No active berth generation is published; pin generation_id explicitly",
            )
        return int(ptr.active_generation_id)

    def load_version_pin(self, generation_id: int) -> dict[str, Any]:
        """Load and integrity-check the full berth version (generation + segment + closures)."""
        gen = self._switch_service.get_generation(int(generation_id))
        if gen is None:
            raise MarinaIndexError(
                ReasonCode.BATCH_VERSION_PIN_MISMATCH,
                f"Pinned generation {generation_id} is not registered",
            )
        seg = self._segment_service.load_generation_snapshot(int(generation_id))
        tomb = self._tombstone_service.load_snapshot(int(generation_id))
        if seg is None or tomb is None:
            raise MarinaIndexError(
                ReasonCode.BATCH_VERSION_PIN_MISMATCH,
                f"Snapshot artifacts missing for pinned generation {generation_id}",
            )
        if seg.segment_digest != gen.segment_digest:
            raise MarinaIndexError(
                ReasonCode.BATCH_VERSION_PIN_MISMATCH,
                f"Segment digest drift for generation {generation_id}",
            )
        if tomb.tombstone_digest != gen.tombstone_digest:
            raise MarinaIndexError(
                ReasonCode.BATCH_VERSION_PIN_MISMATCH,
                f"Tombstone digest drift for generation {generation_id}",
            )
        version_digest = build_version_digest(
            gen.generation_id, gen.config_hash, seg.segment_digest, tomb.tombstone_digest
        )
        return {
            "generation_id": gen.generation_id,
            "config_hash": gen.config_hash,
            "segment_digest": seg.segment_digest,
            "tombstone_digest": tomb.tombstone_digest,
            "version_digest": version_digest,
            "status": gen.status,
            "seg_snap": seg,
            "tomb_snap": tomb,
        }

    # ------------------------------------------------------------- batch lifecycle

    def create_batch(
        self,
        queries: Iterable[dict[str, Any]] | dict[str, Any] | None = None,
        ship_group_id: str | None = None,
        *,
        batch_id: str | None = None,
        group_id: str | None = None,
        generation_id: int | None = None,
        k: int = 5,
        operator_id: str | None = None,
    ) -> BatchTestRecord:
        """Create a batch test bound to one immutable berth version (scores not yet computed).

        Accepts either a query iterable plus explicit fields or a single request dict shaped
        like the HTTP payload (``queries``/``ship_group_id``/``batch_id``/...).
        """
        request: dict[str, Any] = {}
        if isinstance(queries, dict):
            request = queries
            queries = request.get("queries", request.get("ship_queries", []))
            batch_id = batch_id or request.get("batch_id") or request.get("id")
            ship_group_id = (
                ship_group_id
                or request.get("ship_group_id")
                or request.get("group_id")
            )
            group_id = group_id or request.get("group_id")
            generation_id = generation_id or request.get(
                "generation_id", request.get("berth_generation_id")
            )
            k = int(request.get("k", k))
            operator_id = operator_id or request.get("operator_id")
        query_list = [dict(q) for q in (queries or [])]
        if not query_list:
            raise MarinaIndexError(
                "EMPTY_SHIP_GROUP",
                "A batch test requires at least one vessel query (ship group)",
            )
        gen_id = self._resolve_generation_id(generation_id)
        pin = self.load_version_pin(gen_id)
        now = time.time()
        bid = batch_id or f"BATCH-{time.strftime('%Y%m%d%H%M%S', time.localtime(now))}-{uuid.uuid4().hex[:8]}"
        gid = ship_group_id or group_id or f"GROUP-{bid}"
        record = BatchTestRecord(
            batch_id=str(bid),
            ship_group_id=str(gid),
            generation_id=pin["generation_id"],
            config_hash=pin["config_hash"],
            segment_digest=pin["segment_digest"],
            tombstone_digest=pin["tombstone_digest"],
            version_digest=pin["version_digest"],
            k=max(1, int(k)),
            status="CREATED",
            queries=tuple(query_list),
            operator_id=operator_id or self._default_operator,
            created_at=now,
            updated_at=now,
        )
        self._repo.insert_batch(record)
        return record

    # Backwards/alternative naming aliases for the same creation entry point.
    create_batch_test = create_batch
    start_batch = create_batch
    register_batch = create_batch

    def run_batch(self, batch_id: str) -> BatchTestRecord:
        """Score every ship in the batch group against the batch's pinned version."""
        record = self.get_batch(batch_id)
        if record is None:
            raise MarinaIndexError(
                ReasonCode.BATCH_NOT_FOUND, f"Batch {batch_id} does not exist"
            )
        if record.status == "SIGNED":
            raise MarinaIndexError(
                ReasonCode.BATCH_ALREADY_SIGNED,
                f"Batch {batch_id} is already signed; its scores are sealed in the ledger",
            )
        pin = self.load_version_pin(record.generation_id)
        # The stored pin must still identify exactly the snapshots being scored.
        if pin["version_digest"] != record.version_digest:
            raise MarinaIndexError(
                ReasonCode.BATCH_VERSION_PIN_MISMATCH,
                f"Batch {batch_id} pin drifted from generation {record.generation_id}",
            )
        bundle = score_ship_group(
            batch_id=record.batch_id,
            ship_group_id=record.ship_group_id,
            queries=record.queries,
            generation_id=record.generation_id,
            config_hash=record.config_hash,
            segment_digest=record.segment_digest,
            tombstone_digest=record.tombstone_digest,
            version_digest=record.version_digest,
            seg_snap=pin["seg_snap"],
            tomb_snap=pin["tomb_snap"],
            policy=self._policy,
            k=record.k,
        )
        updated = self._repo.update_scores(record.batch_id, bundle, status="SCORED")
        if updated == 0:
            fresh = self.get_batch(record.batch_id)
            if fresh is not None and fresh.status == "SIGNED":
                raise MarinaIndexError(
                    ReasonCode.BATCH_ALREADY_SIGNED,
                    f"Batch {batch_id} was signed concurrently",
                )
        return self.get_batch(record.batch_id)  # type: ignore[return-value]

    def run_batch_test(
        self,
        queries: Iterable[dict[str, Any]] | None = None,
        ship_group_id: str | None = None,
        *,
        batch_id: str | None = None,
        group_id: str | None = None,
        generation_id: int | None = None,
        k: int = 5,
        operator_id: str | None = None,
    ) -> BatchTestRecord:
        """Create and immediately score a ship group on one pinned berth version."""
        record = self.create_batch(
            queries,
            ship_group_id,
            batch_id=batch_id,
            group_id=group_id,
            generation_id=generation_id,
            k=k,
            operator_id=operator_id,
        )
        return self.run_batch(record.batch_id)

    execute_batch = run_batch_test
    evaluate_batch = run_batch_test
    run_ship_group = run_batch_test
    run_batch_evaluation = run_batch_test
    run_batch_eval = run_batch_test

    def get_batch(self, batch_id: str) -> BatchTestRecord | None:
        row = self._repo.get_batch_row(str(batch_id))
        return self._repo.row_to_record(row) if row is not None else None

    def list_batches(self) -> list[BatchTestRecord]:
        return [self._repo.row_to_record(row) for row in self._repo.list_batch_rows()]

    # ------------------------------------------------------------- signing gate

    def evaluate_signing_gate(
        self,
        batch_id_or_record: str | BatchTestRecord,
        *,
        require_published: bool | None = None,
    ) -> SigningDecision:
        """Decide whether the system may sign this batch's scores now."""
        if isinstance(batch_id_or_record, BatchTestRecord):
            record = batch_id_or_record
        else:
            loaded = self.get_batch(str(batch_id_or_record))
            if loaded is None:
                return SigningDecision(
                    batch_id=str(batch_id_or_record),
                    allowed=False,
                    reason_code=ReasonCode.BATCH_NOT_FOUND,
                    checks={"batch_exists": False},
                    blockers=(f"BATCH_NOT_FOUND:{batch_id_or_record}",),
                )
            record = loaded

        checks: dict[str, bool] = {"batch_exists": True}
        blockers: list[str] = []

        queries_present = len(record.queries) > 0
        checks["queries_present"] = queries_present
        if not queries_present:
            blockers.append("NO_SHIP_QUERIES")

        bundle = record.bundle
        scores_completed = record.status in ("SCORED", "SIGNED") and bundle is not None
        checks["scores_completed"] = scores_completed
        if not scores_completed:
            blockers.append("BATCH_NOT_SCORED")

        digest_intact = False
        if bundle is not None:
            recomputed = build_score_digest(
                batch_id=record.batch_id,
                ship_group_id=record.ship_group_id,
                generation_id=record.generation_id,
                version_digest=record.version_digest,
                k=record.k,
                rows=bundle.rows,
            )
            digest_intact = (
                recomputed == bundle.score_digest == record.score_digest
            )
        checks["score_digest_intact"] = digest_intact
        if not digest_intact:
            blockers.append("SCORE_DIGEST_MISMATCH")

        pin_consistent = record.version_digest == build_version_digest(
            record.generation_id,
            record.config_hash,
            record.segment_digest,
            record.tombstone_digest,
        )
        checks["version_pin_consistent"] = pin_consistent
        if not pin_consistent:
            blockers.append("VERSION_PIN_MISMATCH")

        gen = self._switch_service.get_generation(record.generation_id)
        checks["generation_registered"] = gen is not None
        if gen is None:
            blockers.append(f"GENERATION_NOT_REGISTERED:{record.generation_id}")

        snapshots_intact = False
        if gen is not None:
            seg = self._segment_service.load_generation_snapshot(record.generation_id)
            tomb = self._tombstone_service.load_snapshot(record.generation_id)
            snapshots_intact = (
                seg is not None
                and tomb is not None
                and seg.segment_digest == record.segment_digest == gen.segment_digest
                and tomb.tombstone_digest == record.tombstone_digest == gen.tombstone_digest
            )
        checks["snapshots_intact"] = snapshots_intact
        if not snapshots_intact:
            blockers.append("PINNED_SNAPSHOT_DIGEST_MISMATCH")

        published = gen is not None and gen.status in PUBLISHED_GENERATION_STATUSES
        checks["generation_published"] = published
        should_require_published = (
            self._require_published if require_published is None else require_published
        )
        if should_require_published and not published:
            blockers.append(
                f"GENERATION_NOT_PUBLISHED:{gen.status if gen is not None else 'MISSING'}"
            )

        blocking_checks = [
            "batch_exists",
            "queries_present",
            "scores_completed",
            "score_digest_intact",
            "version_pin_consistent",
            "generation_registered",
            "snapshots_intact",
        ]
        if should_require_published:
            blocking_checks.append("generation_published")
        allowed = all(bool(checks[name]) for name in blocking_checks)
        reason = ReasonCode.OK if allowed else ReasonCode.BATCH_NOT_SIGNABLE
        return SigningDecision(
            batch_id=record.batch_id,
            allowed=allowed,
            reason_code=reason,
            checks=checks,
            blockers=tuple(blockers),
        )

    def can_sign(self, batch_id: str, *, require_published: bool | None = None) -> bool:
        return self.evaluate_signing_gate(
            batch_id, require_published=require_published
        ).allowed

    # ----------------------------------------------------------------- signing

    def sign_batch(
        self,
        batch_id: str | None = None,
        *,
        receipt_id: str | None = None,
        operator_id: str | None = None,
        require_published: bool | None = None,
    ) -> BatchTestReceipt:
        """Sign a scored batch and post its exact score bundle to the chained ledger."""
        resolved_id = batch_id
        if resolved_id is None and receipt_id is not None:
            resolved_id = self._batch_id_from_receipt_id(receipt_id)
        if resolved_id is None:
            raise MarinaIndexError(
                ReasonCode.BATCH_NOT_FOUND, "sign_batch requires batch_id or receipt_id"
            )
        record = self.get_batch(str(resolved_id))
        if record is None:
            raise MarinaIndexError(
                ReasonCode.BATCH_NOT_FOUND, f"Batch {resolved_id} does not exist"
            )

        if record.status == "SIGNED" and record.receipt_id:
            return self._build_receipt_from_record(record)

        decision = self.evaluate_signing_gate(
            record, require_published=require_published
        )
        if not decision.allowed:
            raise MarinaIndexError(
                ReasonCode.BATCH_NOT_SIGNABLE,
                f"Batch {record.batch_id} cannot be signed yet: "
                + "; ".join(decision.blockers),
            )
        assert record.bundle is not None
        bundle = record.bundle
        now = time.time()
        business_receipt_id = record.receipt_business_id
        operator = operator_id or record.operator_id

        provisional = BatchTestReceipt(
            receipt_id=business_receipt_id,
            batch_id=record.batch_id,
            ship_group_id=record.ship_group_id,
            generation_id=record.generation_id,
            config_hash=record.config_hash,
            segment_digest=record.segment_digest,
            tombstone_digest=record.tombstone_digest,
            version_digest=record.version_digest,
            k=record.k,
            query_count=bundle.query_count,
            valid_query_count=bundle.valid_query_count,
            empty_relevant_count=bundle.empty_relevant_count,
            macro_ndcg=bundle.macro_ndcg,
            macro_mrr=bundle.macro_mrr,
            macro_recall=bundle.macro_recall,
            score_digest=bundle.score_digest,
            ledger_receipt_id=business_receipt_id,
            ledger_digest="",
            receipt_digest="",
            issued_at=now,
            operator_id=operator,
        )
        receipt_digest = compute_digest(provisional.business_body())

        self._journal_service.log_batch_signing(
            receipt_id=business_receipt_id,
            batch_id=record.batch_id,
            ship_group_id=record.ship_group_id,
            generation_id=record.generation_id,
            reason_code=ReasonCode.BATCH_SIGNED,
            version_pin={
                "generation_id": record.generation_id,
                "config_hash": record.config_hash,
                "segment_digest": record.segment_digest,
                "tombstone_digest": record.tombstone_digest,
                "version_digest": record.version_digest,
            },
            k=record.k,
            macro_metrics={
                "macro_ndcg": bundle.macro_ndcg,
                "macro_mrr": bundle.macro_mrr,
                "macro_recall": bundle.macro_recall,
            },
            score_digest=bundle.score_digest,
            score_rows=[dict(row) for row in bundle.rows],
            receipt_digest=receipt_digest,
            operator_id=operator,
        )
        ledger_row = self._repo.get_journal_entry_row(business_receipt_id)
        ledger_digest = str(ledger_row["digest"]) if ledger_row is not None else ""

        claimed = self._repo.claim_signed(
            record.batch_id,
            receipt_id=business_receipt_id,
            ledger_receipt_id=business_receipt_id,
            ledger_digest=ledger_digest,
            receipt_digest=receipt_digest,
            signed_at=now,
        )
        if claimed == 0:
            fresh = self.get_batch(record.batch_id)
            if fresh is not None and fresh.status == "SIGNED" and fresh.receipt_id:
                return self._build_receipt_from_record(fresh)
            raise MarinaIndexError(
                ReasonCode.BATCH_NOT_SIGNABLE,
                f"Batch {record.batch_id} status changed during signing",
            )

        signed_record = self.get_batch(record.batch_id)
        assert signed_record is not None
        receipt = self._build_receipt_from_record(signed_record)
        self.export_batch_receipts()
        return receipt

    issue_receipt = sign_batch
    sign_receipt = sign_batch
    issue_batch_receipt = sign_batch
    sign_batch_receipt = sign_batch

    def export_batch_receipts(self) -> Path:
        """Atomically export all issued batch receipts as a reconciliation artifact JSON."""
        receipts = [receipt.to_dict() for receipt in self.list_receipts()]
        payload = {
            "artifact": "batch_test_receipts",
            "receipt_count": len(receipts),
            "exported_at": time.time(),
            "receipts": receipts,
        }
        return atomic_write_json(self._view_dir / "batch_receipts.json", payload)

    def _build_receipt_from_record(self, record: BatchTestRecord) -> BatchTestReceipt:
        bundle = record.bundle
        if bundle is None:
            raise MarinaIndexError(
                ReasonCode.BATCH_RECEIPT_MISMATCH,
                f"Signed batch {record.batch_id} has no score bundle",
            )
        return BatchTestReceipt(
            receipt_id=record.receipt_id or record.receipt_business_id,
            batch_id=record.batch_id,
            ship_group_id=record.ship_group_id,
            generation_id=record.generation_id,
            config_hash=record.config_hash,
            segment_digest=record.segment_digest,
            tombstone_digest=record.tombstone_digest,
            version_digest=record.version_digest,
            k=record.k,
            query_count=bundle.query_count,
            valid_query_count=bundle.valid_query_count,
            empty_relevant_count=bundle.empty_relevant_count,
            macro_ndcg=bundle.macro_ndcg,
            macro_mrr=bundle.macro_mrr,
            macro_recall=bundle.macro_recall,
            score_digest=bundle.score_digest,
            ledger_receipt_id=record.ledger_receipt_id or record.receipt_business_id,
            ledger_digest=record.ledger_digest or "",
            receipt_digest=record.receipt_digest or "",
            issued_at=record.signed_at or record.updated_at,
            operator_id=record.operator_id,
        )

    def get_receipt(
        self,
        batch_id: str | None = None,
        *,
        receipt_id: str | None = None,
    ) -> BatchTestReceipt | None:
        record = self._locate_record(batch_id, receipt_id)
        if record is None or record.status != "SIGNED":
            return None
        return self._build_receipt_from_record(record)

    def list_receipts(self) -> list[BatchTestReceipt]:
        return [
            self._build_receipt_from_record(record)
            for record in self.list_batches()
            if record.status == "SIGNED"
        ]

    # ------------------------------------------------------------- verification

    def verify_batch_receipt(
        self,
        batch_id: str | None = None,
        *,
        receipt_id: str | None = None,
    ) -> ReceiptVerification:
        """Cross-check receipt digest, stored scores, and the actual ledger entry."""
        record = self._locate_record(batch_id, receipt_id)
        target_id = receipt_id or (record.receipt_id if record else (f"BATCH-RCPT-{batch_id}" if batch_id else ""))
        if record is None:
            return ReceiptVerification(
                receipt_id=target_id,
                batch_id=str(batch_id or ""),
                verified=False,
                reason_code=ReasonCode.BATCH_NOT_FOUND,
                checks={"batch_exists": False},
                discrepancies=(f"BATCH_NOT_FOUND:{batch_id or receipt_id}",),
            )

        discrepancies: list[str] = []
        checks: dict[str, bool] = {}
        checks["batch_signed"] = record.status == "SIGNED" and bool(record.receipt_id)
        if not checks["batch_signed"]:
            discrepancies.append("BATCH_NOT_SIGNED")

        receipt = None
        if checks["batch_signed"]:
            receipt = self._build_receipt_from_record(record)
            recomputed_receipt_digest = compute_digest(receipt.business_body())
            checks["receipt_digest_valid"] = (
                bool(record.receipt_digest)
                and recomputed_receipt_digest == record.receipt_digest == receipt.receipt_digest
            )
            if not checks["receipt_digest_valid"]:
                discrepancies.append("RECEIPT_DIGEST_MISMATCH")

        ledger_row = (
            self._repo.get_journal_entry_row(record.receipt_id or record.receipt_business_id)
            if record.receipt_id
            else None
        )
        checks["ledger_entry_present"] = ledger_row is not None
        if ledger_row is None:
            discrepancies.append("LEDGER_ENTRY_MISSING")
            ledger_payload: dict[str, Any] = {}
        else:
            try:
                ledger_payload = json.loads(str(ledger_row["payload_json"]))
            except (json.JSONDecodeError, TypeError):
                ledger_payload = {}
                discrepancies.append("LEDGER_PAYLOAD_UNREADABLE")

        bundle = record.bundle
        checks["score_bundle_present"] = bundle is not None
        if bundle is not None and receipt is not None and ledger_row is not None:
            checks["score_digest_matches_ledger"] = (
                receipt.score_digest == bundle.score_digest == record.score_digest
                == str(ledger_payload.get("score_digest", ""))
            )
            if not checks["score_digest_matches_ledger"]:
                discrepancies.append("SCORE_DIGEST_RECEIPT_LEDGER_MISMATCH")

            posted_rows = ledger_payload.get("scores", [])
            receipt_rows_digest = compute_digest(
                [_canonical_score_row(dict(row)) for row in bundle.rows]
            )
            posted_rows_digest = compute_digest(
                [_canonical_score_row(dict(row)) for row in posted_rows]
            )
            checks["posted_scores_match_receipt"] = receipt_rows_digest == posted_rows_digest
            if not checks["posted_scores_match_receipt"]:
                discrepancies.append("POSTED_SCORES_DO_NOT_MATCH_RECEIPT")

            pin_match = ledger_payload.get("version_pin") == {
                "generation_id": record.generation_id,
                "config_hash": record.config_hash,
                "segment_digest": record.segment_digest,
                "tombstone_digest": record.tombstone_digest,
                "version_digest": record.version_digest,
            }
            checks["version_pin_matches_ledger"] = pin_match
            if not pin_match:
                discrepancies.append("VERSION_PIN_RECEIPT_LEDGER_MISMATCH")

            checks["ledger_digest_matches"] = (
                str(ledger_row["digest"]) == record.ledger_digest == receipt.ledger_digest
            )
            if not checks["ledger_digest_matches"]:
                discrepancies.append("LEDGER_DIGEST_MISMATCH")

        chain_ok, chain_errors = self._journal_service.verify_chain()
        checks["journal_chain_valid"] = chain_ok
        if not chain_ok:
            discrepancies.extend(chain_errors)

        verified = all(checks.values()) and not discrepancies
        return ReceiptVerification(
            receipt_id=record.receipt_id or record.receipt_business_id,
            batch_id=record.batch_id,
            verified=verified,
            reason_code=ReasonCode.RECONCILE_VERIFIED if verified else ReasonCode.BATCH_RECEIPT_MISMATCH,
            checks=checks,
            discrepancies=tuple(discrepancies),
        )

    verify_receipt = verify_batch_receipt
    reconcile_receipt = verify_batch_receipt
    check_receipt = verify_batch_receipt

    def _locate_record(
        self,
        batch_id: str | None,
        receipt_id: str | None,
    ) -> BatchTestRecord | None:
        if batch_id is not None:
            return self.get_batch(str(batch_id))
        if receipt_id is not None:
            bid = self._batch_id_from_receipt_id(str(receipt_id))
            return self.get_batch(bid) if bid else None
        return None

    @staticmethod
    def _batch_id_from_receipt_id(receipt_id: str) -> str | None:
        prefix = "BATCH-RCPT-"
        if receipt_id.startswith(prefix):
            return receipt_id[len(prefix) :]
        return None

    # ------------------------------------------------------------- closure work

    def compile_closure_version(
        self,
        raw_notices: Iterable[dict[str, Any] | DredgeClosureNotice],
        *,
        base_closure_version: int | None = None,
        base_generation_id: int | None = None,
        bound_generation_id: int | None = None,
        on_published_target: str = "new_version",
        compile_id: str | None = None,
    ):
        """Compile a new append-only closure version (published records stay immutable)."""
        return self._closure_registry.compile(
            raw_notices,
            base_closure_version=base_closure_version,
            base_generation_id=base_generation_id,
            bound_generation_id=bound_generation_id,
            on_published_target=on_published_target,
            compile_id=compile_id,
        )

    compile_closures = compile_closure_version
    compile_closure_records = compile_closure_version
    append_closure_notices = compile_closure_version

    def analyze_closure_impact(
        self,
        queries: Iterable[dict[str, Any]],
        *,
        baseline_generation_id: int | None = None,
        candidate_notices: Iterable[dict[str, Any] | DredgeClosureNotice] | None = None,
        candidate_closure_version: int | None = None,
        candidate_generation_id: int | None = None,
        baseline_closure_version: int | None = None,
        k: int = 5,
    ):
        """Compute the fast per-vessel recommendation impact of newly compiled closures."""
        query_list = [dict(q) for q in queries]
        base_gen_id = self._resolve_generation_id(baseline_generation_id)
        base_pin = self.load_version_pin(base_gen_id)
        base_seg = base_pin["seg_snap"]
        base_tomb = base_pin["tomb_snap"]

        base_cv = None
        if baseline_closure_version is not None:
            base_cv = self._closure_registry.get_version(int(baseline_closure_version))
            if base_cv is None:
                raise MarinaIndexError(
                    ReasonCode.CLOSURE_VERSION_IMMUTABLE,
                    f"Baseline closure version {baseline_closure_version} missing",
                )
            base_tomb = base_cv.snapshot

        candidate_tomb: Any = None
        candidate_gen_id = candidate_generation_id
        candidate_cv_id = candidate_closure_version
        new_notice_ids: list[str] = []

        if candidate_closure_version is not None:
            cand_cv = self._closure_registry.get_version(int(candidate_closure_version))
            if cand_cv is None:
                raise MarinaIndexError(
                    ReasonCode.CLOSURE_VERSION_IMMUTABLE,
                    f"Candidate closure version {candidate_closure_version} missing",
                )
            candidate_tomb = cand_cv.snapshot
            candidate_cv_id = cand_cv.closure_version
            base_ids = {
                n.notice_id
                for notices in (base_tomb.notices_by_berth.values() if base_tomb else ())
                for n in notices
            }
            new_notice_ids = [
                n.notice_id
                for notices in cand_cv.snapshot.notices_by_berth.values()
                for n in notices
                if n.notice_id not in base_ids
            ]
        elif candidate_generation_id is not None:
            candidate_tomb = self._tombstone_service.load_snapshot(int(candidate_generation_id))
            if candidate_tomb is None:
                raise MarinaIndexError(
                    ReasonCode.BATCH_VERSION_PIN_MISMATCH,
                    f"Candidate generation {candidate_generation_id} has no tombstone snapshot",
                )
            base_ids = {
                n.notice_id
                for notices in (base_tomb.notices_by_berth.values() if base_tomb else ())
                for n in notices
            }
            new_notice_ids = [
                n.notice_id
                for notices in candidate_tomb.notices_by_berth.values()
                for n in notices
                if n.notice_id not in base_ids
            ]
        elif candidate_notices is not None:
            parsed: list[DredgeClosureNotice] = []
            for item in candidate_notices:
                parsed.append(
                    item if isinstance(item, DredgeClosureNotice) else DredgeClosureNotice.from_dict(item)
                )
            candidate_tomb = compile_tombstone_snapshot(
                generation_id=0,
                notices=parsed,
                base_snapshot=base_tomb,
            )
            new_notice_ids = [n.notice_id for n in parsed]
        else:
            raise MarinaIndexError(
                "INVALID_IMPACT_CANDIDATE",
                "Provide candidate_notices, candidate_closure_version, or candidate_generation_id",
            )

        return compute_closure_impact(
            query_list,
            baseline_generation_id=base_gen_id,
            candidate_generation_id=candidate_gen_id,
            baseline_closure_version=baseline_closure_version,
            candidate_closure_version=candidate_cv_id,
            baseline_seg=base_seg,
            baseline_tomb=base_tomb,
            candidate_tomb=candidate_tomb,
            policy=self._policy,
            config_hash=self._config_hash,
            k=k,
            new_notice_ids=new_notice_ids,
        )

    closure_impact = analyze_closure_impact
    impact_of_new_closures = analyze_closure_impact

    # ------------------------------------------------------------- tripartite reconcile

    def reconcile_version_sources(self, view_dir: str | Path | None = None) -> VersionTripartiteReport:
        """Verify published view, in-use pointer, and latest effective ledger record agree."""
        reconciler = VersionTripartiteReconciler(
            self._store, view_dir or self._view_dir
        )
        return reconciler.reconcile()

    reconcile_versions = reconcile_version_sources
    tripartite_reconcile = reconcile_version_sources
    reconcile_view_pointer_ledger = reconcile_version_sources
    reconcile = reconcile_version_sources
    reconcile_three_sources = reconcile_version_sources


# Compatibility class-name aliases for callers/tests using receipt-ledger terminology.
BatchTestReceiptService = BerthBatchEvalService
BatchReceiptLedger = BerthBatchEvalService
