"""Tripartite version reconciliation: published view file vs in-use pointer vs latest effective ledger record."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ..core.harbor_wal import HarborWalStore, ReasonCode, compute_digest
from .batch_store import BatchTestStore
from .contracts import VersionTripartiteReport


def read_published_view(view_dir: str | Path) -> dict[str, Any] | None:
    path = Path(view_dir) / "active_generation_view.json"
    if not path.is_file():
        return None
    return json.loads(path.read_text(encoding="utf-8"))


def verify_view_digest(view: dict[str, Any]) -> bool:
    """Recompute the router's view_digest over the payload excluding the digest field itself."""
    stored = view.get("view_digest")
    if not stored:
        return False
    body = {k: v for k, v in view.items() if k != "view_digest"}
    return compute_digest(body) == str(stored)


class VersionTripartiteReconciler:
    """Compare the three authoritative version sources required by batch receipt reconciliation."""

    def __init__(self, store: HarborWalStore, view_dir: str | Path) -> None:
        self._store = store
        self._view_dir = Path(view_dir)
        self._repo = BatchTestStore(store)

    def reconcile(self) -> VersionTripartiteReport:
        discrepancies: list[str] = []
        checks: dict[str, bool] = {}

        # 1) Published view (atomic JSON snapshot consumed by operators/API readers).
        view = read_published_view(self._view_dir)
        view_present = view is not None
        checks["published_view_present"] = view_present
        if not view_present:
            discrepancies.append(ReasonCode.PUBLISHED_VIEW_MISSING)
            view_gen = None
            view_lock = None
            view_cfg = None
            view_digest_ok = False
        else:
            view_gen = _as_int(view.get("active_generation_id"))
            view_lock = _as_int(view.get("lock_version"))
            view_cfg = view.get("config_hash")
            view_digest_ok = verify_view_digest(view)
            checks["published_view_digest_valid"] = view_digest_ok
            if not view_digest_ok:
                discrepancies.append("PUBLISHED_VIEW_DIGEST_MISMATCH")

        # 2) In-use version (SQLite WAL active pointer with monotonic lock_version).
        ptr = self._store.read_active_pointer()
        ptr_gen = int(ptr.active_generation_id) if ptr.active_generation_id > 0 else None
        ptr_lock = int(ptr.lock_version)
        ptr_cfg = ptr.config_hash
        checks["active_pointer_present"] = ptr_gen is not None and ptr_gen > 0
        if not checks["active_pointer_present"]:
            discrepancies.append("ACTIVE_POINTER_UNBOUND")

        # 3) Ledger latest effective version record (last PUBLISH / rollback / recall entry).
        effective = self._repo.list_effective_version_entries()
        latest = effective[-1] if effective else None
        checks["ledger_effective_record_present"] = latest is not None
        if latest is None:
            discrepancies.append(ReasonCode.LEDGER_EFFECTIVE_RECORD_MISSING)
            ledger_gen = None
            ledger_receipt_id = None
            ledger_kind = None
            ledger_digest = None
            ledger_payload_gen = None
        else:
            ledger_gen = int(latest["generation_id"])
            ledger_receipt_id = str(latest["receipt_id"])
            ledger_kind = str(latest["event_kind"])
            ledger_digest = str(latest["digest"])
            try:
                payload = json.loads(str(latest["payload_json"]))
            except (json.JSONDecodeError, TypeError):
                payload = {}
            ledger_payload_gen = _as_int(
                payload.get("active_generation_id", payload.get("to_generation_id"))
            )
            checks["ledger_payload_generation_consistent"] = (
                ledger_payload_gen is None or ledger_payload_gen == ledger_gen
            )
            if not checks["ledger_payload_generation_consistent"]:
                discrepancies.append(
                    f"LEDGER_PAYLOAD_GENERATION_MISMATCH:{ledger_gen}!={ledger_payload_gen}"
                )

        # Cross-source agreement on the effective generation id.
        ids = [g for g in (view_gen, ptr_gen, ledger_gen) if g is not None]
        generation_ids_agree = bool(ids) and len(set(ids)) == 1
        checks["generation_ids_agree"] = generation_ids_agree
        if not generation_ids_agree:
            discrepancies.append(
                "VERSION_SOURCE_MISMATCH:"
                f"view={view_gen},pointer={ptr_gen},ledger={ledger_gen}"
            )

        # Lock version agreement between the file view and the CAS pointer.
        lock_versions_agree = (
            view_lock is not None and view_lock == ptr_lock and ptr_gen is not None
        )
        checks["lock_versions_agree"] = lock_versions_agree
        if view_present and not lock_versions_agree:
            discrepancies.append(
                f"LOCK_VERSION_MISMATCH:view={view_lock},pointer={ptr_lock}"
            )

        # Config hash agreement across view and pointer (ledger payload usually carries it too).
        config_hashes_agree = bool(view_cfg) and view_cfg == ptr_cfg
        checks["config_hashes_agree"] = config_hashes_agree
        if view_present and not config_hashes_agree:
            discrepancies.append(
                f"CONFIG_HASH_MISMATCH:view={view_cfg},pointer={ptr_cfg}"
            )

        # Chain integrity of the audit ledger (tampered latest record fails here as well).
        from ..marina_gen_journal.service import MarinaGenJournalService

        chain_ok, chain_errors = MarinaGenJournalService(
            store=self._store, export_dir=self._view_dir
        ).verify_chain()
        checks["journal_chain_valid"] = chain_ok
        if not chain_ok:
            discrepancies.extend(chain_errors)

        verified = all(checks.values()) and not discrepancies
        reason = (
            ReasonCode.VERSION_TRIPARTITE_VERIFIED
            if verified
            else ReasonCode.VERSION_TRIPARTITE_MISMATCH
        )
        return VersionTripartiteReport(
            verified=verified,
            reason_code=reason,
            view_generation_id=view_gen,
            pointer_generation_id=ptr_gen,
            ledger_generation_id=ledger_gen,
            view_lock_version=view_lock,
            pointer_lock_version=ptr_lock,
            view_config_hash=str(view_cfg) if view_cfg is not None else None,
            pointer_config_hash=str(ptr_cfg),
            ledger_receipt_id=ledger_receipt_id,
            ledger_event_kind=ledger_kind,
            ledger_digest=ledger_digest,
            checks=checks,
            discrepancies=tuple(discrepancies),
        )


def _as_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None
