"""Top-level orchestration pipeline wiring all seven marina index subpackages."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any, Iterable

from .berth_batch_eval import BerthBatchEvalService
from .berth_delta_stream import BerthDeltaStreamService
from .berth_query_planner import BerthQueryPlannerService, BerthSearchQuery
from .core import HarborWalStore, MarinaIndexError, load_harbor_policy, resolve_state_dir
from .draft_inverted_seg import DraftInvertedSegService
from .dredge_recall_rollback import DredgeRecallRequest, DredgeRecallRollbackService
from .harbor_atomic_switch import HarborAtomicSwitchService
from .marina_gen_journal import MarinaGenJournalService
from .shorepower_tombstone import ShorepowerTombstoneService


def default_sample_dir() -> Path:
    env_dir = os.environ.get("MARINA_SAMPLE_DIR")
    if env_dir:
        return Path(env_dir)
    package_root = Path(__file__).resolve().parents[2]
    candidate = package_root / "sample_data"
    if candidate.is_dir():
        return candidate
    return Path("sample_data")


class MarinaIndexEngine:
    """Facade orchestrating delta ingestion, incremental indexing, switching, search, rollback, and audit."""

    def __init__(
        self,
        state_dir: str | Path | None = None,
        policy_path: str | Path | None = None,
    ) -> None:
        self.state_dir = resolve_state_dir(state_dir)
        self.policy, self.config_hash = load_harbor_policy(policy_path)
        self.store = HarborWalStore(self.state_dir / "harbor_index.db")

        self.delta_service = BerthDeltaStreamService(
            source_priority=self.policy.get("source_priority"),
        )
        self.segment_service = DraftInvertedSegService(
            store=self.store,
            max_cache_entries=int(self.policy.get("cache", {}).get("max_entries", 256)),
        )
        self.tombstone_service = ShorepowerTombstoneService(store=self.store)
        self.switch_service = HarborAtomicSwitchService(
            store=self.store,
            view_dir=self.state_dir,
        )
        self.planner_service = BerthQueryPlannerService(
            segment_service=self.segment_service,
            tombstone_service=self.tombstone_service,
            switch_service=self.switch_service,
            policy=self.policy,
            config_hash=self.config_hash,
        )
        self.rollback_service = DredgeRecallRollbackService(
            segment_service=self.segment_service,
            tombstone_service=self.tombstone_service,
            switch_service=self.switch_service,
        )
        self.journal_service = MarinaGenJournalService(
            store=self.store,
            export_dir=self.state_dir,
        )
        self.batch_eval_service = BerthBatchEvalService(
            store=self.store,
            planner=self.planner_service,
            segment_service=self.segment_service,
            tombstone_service=self.tombstone_service,
            switch_service=self.switch_service,
            journal_service=self.journal_service,
            policy=self.policy,
            config_hash=self.config_hash,
            view_dir=self.state_dir,
        )
        # Alternative facade attribute names for callers that name the subsystem by receipt/batch-test.
        self.batch_test_service = self.batch_eval_service
        self.batch_receipt_service = self.batch_eval_service

    def publish_delta_batch(
        self,
        raw_deltas: Iterable[dict[str, Any]],
        raw_notices: Iterable[dict[str, Any]] = (),
        expected_lock_version: int | None = None,
        incremental: bool = True,
    ) -> dict[str, Any]:
        """Ingest deltas and dredge notices, build segments, and atomically switch active generation."""
        ptr = self.switch_service.current_pointer()
        base_gen_id = ptr.active_generation_id if (incremental and ptr.active_generation_id > 0) else None
        expected_ver = expected_lock_version if expected_lock_version is not None else ptr.lock_version

        ingestion = self.delta_service.ingest_raw_dicts(raw_deltas)
        new_gen_id = self.switch_service.allocate_generation_id()

        seg_snap, seg_report = self.segment_service.build_and_persist_generation(
            generation_id=new_gen_id,
            config_hash=self.config_hash,
            resolved_berths=ingestion.resolved_berths,
            deleted_berth_ids=ingestion.deleted_berth_ids,
            base_generation_id=base_gen_id,
            draft_bucket_step_m=float(self.policy.get("draft_bucket_step_m", 0.5)),
            loa_bucket_step_m=float(self.policy.get("loa_bucket_step_m", 3.0)),
        )
        tomb_snap = self.tombstone_service.compile_and_persist(
            generation_id=new_gen_id,
            raw_notices=raw_notices,
            base_generation_id=base_gen_id,
        )
        self.switch_service.stage_generation(
            generation_id=new_gen_id,
            config_hash=self.config_hash,
            segment_digest=seg_snap.segment_digest,
            tombstone_digest=tomb_snap.tombstone_digest,
            parent_generation_id=base_gen_id,
            metadata={
                "batch_digest": ingestion.batch_digest,
                "conflict_count": len(ingestion.conflicts),
                "overlap_count": len(tomb_snap.overlap_conflicts),
            },
        )
        switch_res = self.switch_service.publish_generation(
            generation_id=new_gen_id,
            expected_lock_version=expected_ver,
        )
        journal_entry = self.journal_service.log_publish(
            switch_result=switch_res,
            batch_digest=ingestion.batch_digest,
            segment_digest=seg_snap.segment_digest,
            tombstone_digest=tomb_snap.tombstone_digest,
        )
        return {
            "ingestion": ingestion.to_dict(),
            "segment_report": seg_report.to_dict(),
            "tombstone_digest": tomb_snap.tombstone_digest,
            "overlap_conflicts": [c.to_dict() for c in tomb_snap.overlap_conflicts],
            "switch_result": switch_res.to_dict(),
            "journal_receipt": journal_entry.to_dict(),
        }

    def search_berths(self, raw_query: dict[str, Any]) -> dict[str, Any]:
        query = BerthSearchQuery.from_dict(raw_query)
        return self.planner_service.search(query).to_dict()

    def evaluate_queries(self, raw_queries: Iterable[dict[str, Any]], k: int = 5) -> dict[str, Any]:
        report = self.planner_service.evaluate_suite(raw_queries, k=k)
        self.journal_service.log_evaluation(report)
        return report.to_dict()

    def issue_dredge_recall(self, raw_recall: dict[str, Any], expected_lock_version: int | None = None) -> dict[str, Any]:
        req = DredgeRecallRequest.from_dict(raw_recall)
        receipt = self.rollback_service.issue_dredge_recall(
            request=req,
            config_hash=self.config_hash,
            expected_lock_version=expected_lock_version,
        )
        self.journal_service.log_rollback_receipt(receipt)
        return receipt.to_dict()

    def rollback(
        self,
        target_generation_id: int,
        reason: str = "Dredge recall reverted",
        expected_lock_version: int | None = None,
    ) -> dict[str, Any]:
        receipt = self.rollback_service.rollback_to_generation(
            target_generation_id=target_generation_id,
            reason=reason,
            expected_lock_version=expected_lock_version,
        )
        self.journal_service.log_rollback_receipt(receipt)
        return receipt.to_dict()

    def reconcile(self, window_start: int = 1764910800, window_end: int = 1764925200) -> dict[str, Any]:
        ptr = self.switch_service.current_pointer()
        seg_snap = self.segment_service.load_generation_snapshot(ptr.active_generation_id)
        tomb_snap = self.tombstone_service.load_snapshot(ptr.active_generation_id)
        all_ids = sorted(seg_snap.docs.keys()) if seg_snap else []
        open_ids, _ = self.tombstone_service.filter_open_berths(
            snapshot=tomb_snap,
            berth_ids=all_ids,
            window_start=window_start,
            window_end=window_end,
        )
        tomb_count = len(all_ids) - len(open_ids)
        report = self.journal_service.reconcile_generation(
            total_indexed_berths=len(all_ids),
            tombstoned_berths_count=tomb_count,
            open_berths_count=len(open_ids),
        )
        return report.to_dict()

    # ------------------------------------------------- M8 batch test receipts

    def run_batch_test(
        self,
        raw_queries: Iterable[dict[str, Any]],
        ship_group_id: str | None = None,
        *,
        batch_id: str | None = None,
        group_id: str | None = None,
        generation_id: int | None = None,
        k: int = 5,
    ) -> dict[str, Any]:
        """Run a ship-group batch pinned to one berth version and return scored record."""
        record = self.batch_eval_service.run_batch_test(
            queries=raw_queries,
            ship_group_id=ship_group_id,
            batch_id=batch_id,
            group_id=group_id,
            generation_id=generation_id,
            k=k,
        )
        return record.to_dict()

    def run_batch(self, batch_id: str) -> dict[str, Any]:
        """Score an already-created batch against its pinned version."""
        return self.batch_eval_service.run_batch(batch_id).to_dict()

    def get_batch(self, batch_id: str) -> dict[str, Any] | None:
        record = self.batch_eval_service.get_batch(batch_id)
        return record.to_dict() if record is not None else None

    def sign_batch_receipt(
        self,
        batch_id: str | None = None,
        *,
        receipt_id: str | None = None,
        require_published: bool | None = None,
    ) -> dict[str, Any]:
        """Apply the system signing gate, post scores to the ledger, and issue the receipt."""
        receipt = self.batch_eval_service.sign_batch(
            batch_id,
            receipt_id=receipt_id,
            require_published=require_published,
        )
        return receipt.to_dict()

    def verify_batch_receipt(
        self,
        batch_id: str | None = None,
        *,
        receipt_id: str | None = None,
    ) -> dict[str, Any]:
        """Reconcile a issued receipt against the batch store and the chained ledger."""
        verification = self.batch_eval_service.verify_batch_receipt(
            batch_id, receipt_id=receipt_id
        )
        return verification.to_dict()

    def list_batch_receipts(self) -> list[dict[str, Any]]:
        return [r.to_dict() for r in self.batch_eval_service.list_receipts()]

    def compile_closure_version(
        self,
        raw_notices: Iterable[dict[str, Any]],
        *,
        base_closure_version: int | None = None,
        base_generation_id: int | None = None,
        bound_generation_id: int | None = None,
        on_published_target: str = "new_version",
    ) -> dict[str, Any]:
        """Compile an append-only closure version without rewriting published records."""
        record = self.batch_eval_service.compile_closure_version(
            raw_notices,
            base_closure_version=base_closure_version,
            base_generation_id=base_generation_id,
            bound_generation_id=bound_generation_id,
            on_published_target=on_published_target,
        )
        return record.to_dict()

    def analyze_closure_impact(
        self,
        raw_queries: Iterable[dict[str, Any]],
        *,
        baseline_generation_id: int | None = None,
        candidate_notices: Iterable[dict[str, Any]] | None = None,
        candidate_closure_version: int | None = None,
        candidate_generation_id: int | None = None,
        k: int = 5,
    ) -> dict[str, Any]:
        """Fast impact view: which vessels' recommendations move under new closures."""
        report = self.batch_eval_service.analyze_closure_impact(
            raw_queries,
            baseline_generation_id=baseline_generation_id,
            candidate_notices=candidate_notices,
            candidate_closure_version=candidate_closure_version,
            candidate_generation_id=candidate_generation_id,
            k=k,
        )
        return report.to_dict()

    def reconcile_version_sources(self) -> dict[str, Any]:
        """Three-way check: published view file, in-use pointer, latest effective ledger record."""
        report = self.batch_eval_service.reconcile_version_sources()
        return report.to_dict()

    def get_state_summary(self) -> dict[str, Any]:
        ptr = self.switch_service.current_pointer()
        gens = [g.to_dict() for g in self.switch_service.list_generations()]
        chain_ok, chain_errs = self.journal_service.verify_chain()
        return {
            "active_generation_id": ptr.active_generation_id,
            "config_hash": ptr.config_hash,
            "lock_version": ptr.lock_version,
            "generations_count": len(gens),
            "generations": gens,
            "segment_cache": self.segment_service.get_cache_telemetry(),
            "journal_chain_valid": chain_ok,
            "journal_chain_errors": chain_errs,
        }


def run_demo_workflow(
    state_dir: str | Path | None = None,
    sample_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Execute full end-to-end publish -> search/eval -> dredge recall -> rollback -> reconcile demo."""
    sdir = Path(sample_dir) if sample_dir else default_sample_dir()
    deltas_doc = json.loads((sdir / "harbor_berth_deltas.json").read_text(encoding="utf-8"))
    dredge_doc = json.loads((sdir / "dredge_closure_notices.json").read_text(encoding="utf-8"))
    queries_doc = json.loads((sdir / "vessel_queries_eval.json").read_text(encoding="utf-8"))

    engine = MarinaIndexEngine(state_dir=state_dir)
    publish_res = engine.publish_delta_batch(
        raw_deltas=deltas_doc["deltas"],
        raw_notices=dredge_doc["notices"],
    )
    gen1_id = publish_res["switch_result"]["active_generation_id"]
    eval_gen1 = engine.evaluate_queries(queries_doc["queries"], k=5)

    recall_res = engine.issue_dredge_recall(dredge_doc["emergency_dredge_batch"])
    search_during_recall = engine.search_berths(queries_doc["queries"][0])

    rollback_res = engine.rollback(
        target_generation_id=gen1_id,
        reason="Emergency channel depth cleared after tug survey",
    )
    search_after_rollback = engine.search_berths(queries_doc["queries"][0])
    reconcile_res = engine.reconcile()

    return {
        "mode": "demo",
        "published_generation_id": gen1_id,
        "eval_gen1": eval_gen1,
        "emergency_recall": recall_res,
        "search_during_recall_cache_status": search_during_recall["cache_status"],
        "tombstoned_during_recall": search_during_recall["tombstoned_berths"],
        "rollback_receipt": rollback_res,
        "search_after_rollback_cache_status": search_after_rollback["cache_status"],
        "reconciliation": reconcile_res,
    }


def run_degraded_workflow(
    state_dir: str | Path | None = None,
    sample_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Execute degraded edge-case suite covering all eight registered depth traps."""
    sdir = Path(sample_dir) if sample_dir else default_sample_dir()
    deltas_doc = json.loads((sdir / "harbor_berth_deltas.json").read_text(encoding="utf-8"))
    dredge_doc = json.loads((sdir / "dredge_closure_notices.json").read_text(encoding="utf-8"))
    queries_doc = json.loads((sdir / "vessel_queries_eval.json").read_text(encoding="utf-8"))

    engine = MarinaIndexEngine(state_dir=state_dir)
    reversed_deltas = list(reversed(deltas_doc["deltas"]))
    pub_forward = engine.publish_delta_batch(
        raw_deltas=deltas_doc["deltas"],
        raw_notices=dredge_doc["notices"],
    )
    stale_attempt = engine.switch_service.publish_generation(
        generation_id=pub_forward["switch_result"]["active_generation_id"],
        expected_lock_version=0,
    )
    reversed_ingest = engine.delta_service.ingest_raw_dicts(reversed_deltas)
    stress = queries_doc["degraded_stress_cases"]
    calibration = engine.planner_service.calibrate_logits(stress["extreme_logits"])
    eval_report = engine.evaluate_queries(queries_doc["queries"], k=5)

    return {
        "mode": "degraded",
        "order_invariant_digest_match": (
            pub_forward["ingestion"]["batch_digest"] == reversed_ingest.batch_digest
        ),
        "priority_conflicts_resolved": len(reversed_ingest.conflicts),
        "merged_adjacent_intervals": reversed_ingest.merged_adjacent_intervals,
        "dredge_overlap_conflicts": len(pub_forward["overlap_conflicts"]),
        "stale_cas_rejected": not stale_attempt.committed,
        "stale_cas_reason": stale_attempt.reason_code,
        "extreme_logits_prob_sum": round(calibration["prob_sum"], 8),
        "empty_relevant_count": eval_report["empty_relevant_count"],
    }


def run_batch_receipt_demo(
    state_dir: str | Path | None = None,
    sample_dir: str | Path | None = None,
) -> dict[str, Any]:
    """Demonstrate pinned batch scoring, fast closure impact, immutable closures, and receipt reconciliation."""
    sdir = Path(sample_dir) if sample_dir else default_sample_dir()
    deltas_doc = json.loads((sdir / "harbor_berth_deltas.json").read_text(encoding="utf-8"))
    dredge_doc = json.loads((sdir / "dredge_closure_notices.json").read_text(encoding="utf-8"))
    queries_doc = json.loads((sdir / "vessel_queries_eval.json").read_text(encoding="utf-8"))
    queries = queries_doc["queries"]

    engine = MarinaIndexEngine(state_dir=state_dir)
    pub1 = engine.publish_delta_batch(
        raw_deltas=deltas_doc["deltas"],
        raw_notices=dredge_doc["notices"],
    )
    gen1 = pub1["switch_result"]["active_generation_id"]
    gen1_tomb_digest = pub1["tombstone_digest"]

    # Group A: two named vessels tested against the single published berth version gen1.
    group_a = [queries[0], queries[1]]
    batch_a = engine.run_batch_test(
        group_a,
        ship_group_id="GROUP-A-PIER12",
        batch_id="BATCH-DEMO-A",
        generation_id=gen1,
        k=5,
    )
    score_digest_a = batch_a["score_digest"]

    # A new dredge closure lands while batch A is running; duty officer wants the impact NOW.
    new_closure_notice = {
        "notice_id": "DRG-NEW-A01",
        "berth_id": "A-01",
        "closure_type": "dredge_excavation",
        "reason_code": "CONCURRENT_DREDGE_IMPACT",
        "start_epoch": 1764910800,
        "end_epoch": 1764925200,
        "shorepower_offline": ["30A", "50A"],
        "priority": 95,
    }
    impact = engine.analyze_closure_impact(
        group_a,
        baseline_generation_id=gen1,
        candidate_notices=[new_closure_notice],
        k=5,
    )

    # Closure side commits a new berth version (gen2) without touching gen1's records.
    pub2 = engine.publish_delta_batch(
        raw_deltas=deltas_doc["deltas"],
        raw_notices=[*dredge_doc["notices"], new_closure_notice],
    )
    gen2 = pub2["switch_result"]["active_generation_id"]

    # Batch A scores remain exactly on gen1 even though the active version moved to gen2.
    batch_a_reloaded = engine.batch_eval_service.get_batch("BATCH-DEMO-A")
    batch_a_pin_unchanged = (
        batch_a_reloaded is not None
        and batch_a_reloaded.generation_id == gen1
        and batch_a_reloaded.score_digest == score_digest_a
    )

    receipt_a = engine.sign_batch_receipt("BATCH-DEMO-A")
    verify_a = engine.verify_batch_receipt("BATCH-DEMO-A")

    # Same berth version gen1, swap to a different ship group and retest.
    group_b = [queries[1], queries[2]]
    batch_b = engine.run_batch_test(
        group_b,
        ship_group_id="GROUP-B-SUPERyacht",
        batch_id="BATCH-DEMO-B",
        generation_id=gen1,
        k=5,
    )
    receipt_b = engine.sign_batch_receipt("BATCH-DEMO-B")
    verify_b = engine.verify_batch_receipt("BATCH-DEMO-B")

    # Published gen1 closure records are untouched; strict in-place rewrite is rejected.
    gen1_tomb_after = engine.tombstone_service.load_snapshot(gen1)
    gen1_records_unchanged = (
        gen1_tomb_after is not None
        and gen1_tomb_after.tombstone_digest == gen1_tomb_digest
    )
    strict_rewrite_rejected = False
    strict_reason = None
    try:
        engine.compile_closure_version(
            [new_closure_notice],
            bound_generation_id=gen1,
            on_published_target="reject",
        )
    except MarinaIndexError as exc:
        strict_rewrite_rejected = True
        strict_reason = exc.reason_code

    # Default compilation path appends a new immutable closure version instead of rewriting.
    closure_v = engine.compile_closure_version(
        [new_closure_notice],
        base_generation_id=gen1,
        bound_generation_id=gen1,
    )
    closure_versions = engine.batch_eval_service.list_closure_versions() if hasattr(
        engine.batch_eval_service, "list_closure_versions"
    ) else engine.batch_eval_service.closure_registry.list_versions()

    tripartite = engine.reconcile_version_sources()

    return {
        "mode": "batch_receipt_demo",
        "published_generation_1": gen1,
        "published_generation_2": gen2,
        "batch_a": {
            "batch_id": batch_a["batch_id"],
            "ship_group_id": batch_a["ship_group_id"],
            "generation_id": batch_a["generation_id"],
            "score_digest": score_digest_a,
            "macro_ndcg": batch_a["report"]["macro_ndcg"],
            "status": batch_a["status"],
        },
        "closure_impact": {
            "reason_code": impact["reason_code"],
            "affected_vessel_count": impact["affected_vessel_count"],
            "affected_vessel_ids": impact["affected_vessel_ids"],
            "newly_tombstoned_berth_ids": impact["newly_tombstoned_berth_ids"],
            "items": impact["items"],
        },
        "batch_a_pin_unchanged_after_concurrent_publish": batch_a_pin_unchanged,
        "receipt_a": receipt_a,
        "verify_a": verify_a,
        "batch_b": {
            "batch_id": batch_b["batch_id"],
            "ship_group_id": batch_b["ship_group_id"],
            "generation_id": batch_b["generation_id"],
            "score_digest": batch_b["score_digest"],
            "status": batch_b["status"],
        },
        "receipt_b": receipt_b,
        "verify_b": verify_b,
        "gen1_closure_records_unchanged": gen1_records_unchanged,
        "strict_published_rewrite_rejected": strict_rewrite_rejected,
        "strict_published_rewrite_reason": strict_reason,
        "new_closure_version": closure_v,
        "closure_version_count": len(closure_versions),
        "tripartite_reconciliation": tripartite,
    }
