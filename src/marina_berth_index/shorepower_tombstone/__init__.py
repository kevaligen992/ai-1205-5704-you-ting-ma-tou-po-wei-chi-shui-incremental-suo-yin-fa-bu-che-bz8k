"""M3: Dredge closure half-open window tombstones and shore-power outage masks."""

from .contracts import (
    DredgeClosureNotice,
    OverlapConflictRecord,
    TombstoneEvaluation,
    TombstoneSnapshot,
)
from .service import ShorepowerTombstoneService
from .tombstone_bitmap import (
    compile_tombstone_snapshot,
    evaluate_berth_window,
    half_open_overlaps,
)

__all__ = [
    "DredgeClosureNotice",
    "OverlapConflictRecord",
    "ShorepowerTombstoneService",
    "TombstoneEvaluation",
    "TombstoneSnapshot",
    "compile_tombstone_snapshot",
    "evaluate_berth_window",
    "half_open_overlaps",
]
