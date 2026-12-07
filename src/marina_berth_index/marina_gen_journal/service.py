"""Public facade service for M7 generation journal and reconciliation."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from ..berth_query_planner.contracts import EvalSuiteReport
from ..core.harbor_wal import HarborWalStore
from ..dredge_recall_rollback.contracts import RollbackReceipt
from ..harbor_atomic_switch.contracts import AtomicSwitchResult
from .contracts import JournalEntryRecord, ReconciliationReport
from .receipt_ledger import ReceiptLedger


class MarinaGenJournalService:
    """Record generation publish/rollback/eval receipts and reconcile harbor state."""

    def __init__(self, store: HarborWalStore, export_dir: Path | None = None) -> None:
        self._ledger = ReceiptLedger(store=store, export_dir=export_dir)

    def log_publish(
        self,
        switch_result: AtomicSwitchResult,
        batch_digest: str,
        segment_digest: str,
        tombstone_digest: str,
    ) -> JournalEntryRecord:
        receipt_id = (
            f"PUB-{switch_result.active_generation_id}-"
            f"v{switch_result.new_lock_version}-{switch_result.view_digest[:8]}"
        )
        return self._ledger.append_receipt(
            receipt_id=receipt_id,
            generation_id=switch_result.active_generation_id,
            event_kind="PUBLISH",
            reason_code=switch_result.reason_code,
            payload={
                "previous_generation_id": switch_result.previous_generation_id,
                "config_hash": switch_result.config_hash,
                "batch_digest": batch_digest,
                "segment_digest": segment_digest,
                "tombstone_digest": tombstone_digest,
                "lock_version": switch_result.new_lock_version,
            },
        )

    def log_rollback_receipt(self, receipt: RollbackReceipt) -> JournalEntryRecord:
        return self._ledger.append_receipt(
            receipt_id=receipt.receipt_id,
            generation_id=receipt.to_generation_id,
            event_kind=receipt.operation_kind,
            reason_code=receipt.reason_code,
            payload=receipt.to_dict(),
        )

    def log_evaluation(self, eval_report: EvalSuiteReport) -> JournalEntryRecord:
        receipt_id = f"EVAL-G{eval_report.generation_id}-{eval_report.config_hash[:8]}"
        return self._ledger.append_receipt(
            receipt_id=receipt_id,
            generation_id=eval_report.generation_id,
            event_kind="EVALUATION",
            reason_code="OK",
            payload={
                "config_hash": eval_report.config_hash,
                "k": eval_report.k,
                "valid_queries": eval_report.valid_queries,
                "empty_relevant_count": eval_report.empty_relevant_count,
                "macro_ndcg": eval_report.macro_ndcg,
                "macro_mrr": eval_report.macro_mrr,
                "macro_recall": eval_report.macro_recall,
            },
        )

    def log_batch_signing(
        self,
        *,
        receipt_id: str,
        batch_id: str,
        ship_group_id: str,
        generation_id: int,
        reason_code: str,
        version_pin: dict[str, Any],
        k: int,
        macro_metrics: dict[str, float],
        score_digest: str,
        score_rows: list[dict[str, Any]],
        receipt_digest: str,
        operator_id: str = "batch_test_duty",
        extra: dict[str, Any] | None = None,
    ) -> JournalEntryRecord:
        """Post a signed batch-test score bundle to the chained ledger (event BATCH_SIGNED).

        The receipt issued to the duty officer is reconstructed/verified against this exact
        appended record, so receipt contents and posted scores cannot diverge.
        """
        payload: dict[str, Any] = {
            "batch_id": batch_id,
            "ship_group_id": ship_group_id,
            "operator_id": operator_id,
            "k": k,
            "version_pin": dict(version_pin),
            "macro_ndcg": macro_metrics.get("macro_ndcg", 0.0),
            "macro_mrr": macro_metrics.get("macro_mrr", 0.0),
            "macro_recall": macro_metrics.get("macro_recall", 0.0),
            "query_count": len(score_rows),
            "score_digest": score_digest,
            "scores": list(score_rows),
            "receipt_digest": receipt_digest,
        }
        if extra:
            payload.update(extra)
        return self._ledger.append_receipt(
            receipt_id=receipt_id,
            generation_id=generation_id,
            event_kind="BATCH_SIGNED",
            reason_code=reason_code,
            payload=payload,
        )

    def get_entry(self, receipt_id: str) -> JournalEntryRecord | None:
        """Load one chained journal entry by its unique receipt id."""
        for entry in self._ledger.list_entries(limit=100000):
            if entry.receipt_id == receipt_id:
                return entry
        return None

    def list_entries(self, limit: int = 100) -> list[JournalEntryRecord]:
        return self._ledger.list_entries(limit=limit)

    def verify_chain(self) -> tuple[bool, list[str]]:
        return self._ledger.verify_chain()

    def reconcile_generation(
        self,
        total_indexed_berths: int,
        tombstoned_berths_count: int,
        open_berths_count: int,
    ) -> ReconciliationReport:
        return self._ledger.reconcile_active_generation(
            total_indexed_berths=total_indexed_berths,
            tombstoned_berths_count=tombstoned_berths_count,
            open_berths_count=open_berths_count,
        )
