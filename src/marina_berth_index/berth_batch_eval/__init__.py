"""M8: Pinned-version berth batch testing with reconciliation-capable signed receipts.

Public facade exports the batch evaluation service, receipt/decision/report contracts,
append-only closure version registry, and tripartite version reconciler.
"""

from .batch_store import BatchTestStore
from .closure_registry import ClosureVersionRegistry, assert_published_closure_immutable
from .contracts import (
    BatchScoreBundle,
    BatchTestReceipt,
    BatchTestRecord,
    BatchStatus,
    ClosureImpactItem,
    ClosureImpactReport,
    ClosureVersionRecord,
    ReceiptVerification,
    SigningDecision,
    VersionTripartiteReport,
    build_score_digest,
    build_version_digest,
)
from .service import BerthBatchEvalService
from .version_reconcile import VersionTripartiteReconciler

# Descriptive aliases used by callers that think of the subsystem as "batch receipt".
BatchReceiptService = BerthBatchEvalService
BatchTestService = BerthBatchEvalService
BatchTestReceiptService = BerthBatchEvalService
BatchReceiptLedger = BerthBatchEvalService

__all__ = [
    "BatchReceiptLedger",
    "BatchReceiptService",
    "BatchScoreBundle",
    "BatchTestReceipt",
    "BatchTestRecord",
    "BatchTestReceiptService",
    "BatchTestService",
    "BatchStatus",
    "BatchTestStore",
    "BerthBatchEvalService",
    "ClosureImpactItem",
    "ClosureImpactReport",
    "ClosureVersionRecord",
    "ClosureVersionRegistry",
    "ReceiptVerification",
    "SigningDecision",
    "VersionTripartiteReport",
    "VersionTripartiteReconciler",
    "assert_published_closure_immutable",
    "build_score_digest",
    "build_version_digest",
]
