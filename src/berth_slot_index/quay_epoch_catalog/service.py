"""M3 服务门面：泊位索引世代发布、活跃快照读取、CAS 切换、旧段回收与分层增量发布编排。"""

from __future__ import annotations

from dataclasses import replace
from typing import Any, Iterable

from berth_slot_index.core.quay_wal_store import (
    QuayWalStore,
    TerminalIndexConfig,
    load_terminal_config,
)
from berth_slot_index.draft_inverted_seg.contracts import InvertedSegmentSnapshot
from berth_slot_index.draft_inverted_seg.service import DraftInvertedSegService
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec
from berth_slot_index.vessel_delta_ingest.service import VesselDeltaIngestService
from .contracts import (
    ActiveEpochPointer,
    EpochMetadata,
    EpochNotFoundError,
    EpochSnapshot,
    TieredPublishOutcome,
)
from .delta_chain import (
    count_pending_layers,
    publish_delta_epoch_cas,
)
from .epoch_ledger import (
    delete_reclaimable_epochs,
    fetch_active_pointer,
    list_all_epochs,
    publish_epoch_cas,
    read_epoch_snapshot,
    switch_active_epoch_cas,
)


class QuayEpochCatalogService:
    """管理 SQLite WAL 世代指针、快照查询与乐观锁切换。"""

    def __init__(self, store: QuayWalStore) -> None:
        self.store = store

    def get_active_pointer(self) -> ActiveEpochPointer | None:
        return fetch_active_pointer(self.store)

    def publish_epoch(
        self,
        version_tag: str,
        slots: Iterable[BerthSlotSpec],
        segment: InvertedSegmentSnapshot,
        expected_lock_version: int | None = None,
        status: str = "ACTIVE",
        note: str = "",
    ) -> tuple[EpochMetadata, ActiveEpochPointer]:
        return publish_epoch_cas(
            store=self.store,
            version_tag=version_tag,
            slots=slots,
            segment=segment,
            expected_lock_version=expected_lock_version,
            status=status,
            note=note,
        )

    def switch_active_epoch(
        self,
        target_epoch_id: int,
        expected_lock_version: int,
        mark_aborted_status: str = "ROLLED_BACK",
    ) -> tuple[EpochMetadata, ActiveEpochPointer, int]:
        return switch_active_epoch_cas(
            store=self.store,
            target_epoch_id=target_epoch_id,
            expected_lock_version=expected_lock_version,
            mark_aborted_status=mark_aborted_status,
        )

    def load_epoch_snapshot(self, epoch_id: int) -> EpochSnapshot:
        return read_epoch_snapshot(self.store, epoch_id)

    def load_active_snapshot(self) -> EpochSnapshot:
        pointer = self.get_active_pointer()
        if pointer is None:
            raise EpochNotFoundError("no active epoch published yet")
        return read_epoch_snapshot(self.store, pointer.active_epoch_id)

    def list_epochs(self) -> list[EpochMetadata]:
        return list_all_epochs(self.store)

    def find_previous_safe_epoch(self, exclude_epoch_id: int) -> EpochMetadata | None:
        epochs = list_all_epochs(self.store)
        candidates = [
            ep
            for ep in epochs
            if ep.epoch_id != exclude_epoch_id
            and ep.status not in {"ROLLED_BACK", "RECLAIMED"}
        ]
        if not candidates:
            return None
        return candidates[-1]

    def reclaim_old_epochs(
        self,
        retain_recent: int,
        pinned_epoch_ids: Iterable[int] = (),
    ) -> list[int]:
        return delete_reclaimable_epochs(
            store=self.store,
            retain_recent=retain_recent,
            pinned_epoch_ids=pinned_epoch_ids,
        )

    def count_pending_layers(self, epoch_id: int) -> int:
        """统计自指定世代向上连续的 DELTA 分层段层数（不含最近 BASE 世代）。"""
        with self.store.read_connection() as conn:
            return count_pending_layers(conn, epoch_id)


class TieredDeltaPublishService:
    """分层增量发布编排（TRAP-61 / TRAP-62 / TRAP-63）。

    将船舶档期增量批次挂为多层 DELTA 小段以压住发版写放大；当待整理
    层数或墓碑占比越过配置阈值时，自动整段整理为自包含 BASE 世代，
    在发版算力与检索相关性新鲜度之间取平衡。检索入口始终读取物化后
    的逻辑整段视图，分层与整段整理后的排序、吃水余量与得分数值等价。
    """

    def __init__(
        self,
        store: QuayWalStore,
        catalog: QuayEpochCatalogService | None = None,
        config: TerminalIndexConfig | None = None,
    ) -> None:
        self.store = store
        self.catalog = catalog or QuayEpochCatalogService(store)
        self.config = config or load_terminal_config()
        self.ingest = VesselDeltaIngestService(self.config)
        self.seg_service = DraftInvertedSegService(self.config)

    def publish_batch(
        self,
        *,
        batch_id: str,
        raw_events: Iterable[Any],
        version_tag: str | None = None,
        expected_lock_version: int | None = None,
        note: str = "",
    ) -> TieredPublishOutcome:
        pointer = self.catalog.get_active_pointer()
        if pointer is None:
            parent_view: EpochSnapshot | None = None
            existing_live: tuple[BerthSlotSpec, ...] = ()
            pending_layers = 0
        else:
            parent_view = self.catalog.load_active_snapshot()
            existing_live = parent_view.live_slots()
            with self.store.read_connection() as conn:
                pending_layers = count_pending_layers(conn, pointer.active_epoch_id)

        batch = self.ingest.ingest_batch(
            batch_id,
            raw_events,
            existing_live_slots=existing_live,
        )

        # 本层增量记录：存活 upsert + 撤船墓碑（最终状态口径，同批次撤后重发以存活为准）
        merged_live_keys = {slot.slot_key for slot in batch.merged_live_slots}
        delta_live = [
            slot for slot in batch.accepted_upserts if slot.slot_key in merged_live_keys
        ]
        parent_live_by_key = {slot.slot_key: slot for slot in existing_live}
        delta_tombstones = [
            replace(parent_live_by_key[key], is_tombstone=True)
            for key in batch.accepted_withdrawals
            if key in parent_live_by_key and key not in merged_live_keys
        ]
        delta_records = sorted(
            [*delta_live, *delta_tombstones],
            key=lambda s: s.slot_key,
        )
        delta_segment = self.seg_service.build_segment(delta_live).snapshot

        # 发布前评估整段整理触发条件（整理太勤耗算力，太晚拉偏相关性）
        merged_records: dict[str, BerthSlotSpec] = {
            slot.slot_key: slot for slot in (parent_view.slots if parent_view else ())
        }
        for record in delta_records:
            merged_records[record.slot_key] = record
        live_count = sum(1 for rec in merged_records.values() if not rec.is_tombstone)
        tomb_count = len(merged_records) - live_count
        total = live_count + tomb_count
        tomb_ratio = (tomb_count / total) if total > 0 else 0.0

        collapse_reason: str | None = None
        if pointer is None:
            collapse_reason = "initial_base_epoch"
        elif pending_layers + 1 > self.config.max_pending_layers:
            collapse_reason = "pending_layers_exceeded"
        elif tomb_count > 0 and tomb_ratio >= self.config.tombstone_ratio_trigger:
            collapse_reason = "tombstone_ratio_triggered"

        next_ver = (pointer.lock_version + 1) if pointer else 1
        tag = version_tag or f"{batch.batch_id}-v{next_ver}"

        if collapse_reason is not None:
            # 整段整理：以全量存活记录发布自包含 BASE 世代并清除墓碑层
            merged_segment = self.seg_service.build_segment(batch.merged_live_slots).snapshot
            meta, new_pointer = self.catalog.publish_epoch(
                version_tag=tag,
                slots=batch.merged_live_slots,
                segment=merged_segment,
                expected_lock_version=expected_lock_version,
                note=note or f"tiered publish collapsed to base ({collapse_reason})",
            )
            return TieredPublishOutcome(
                epoch=meta,
                pointer=new_pointer,
                batch=batch,
                merged_segment=merged_segment,
                delta_segment_digest=merged_segment.segment_digest,
                layer_kind="BASE",
                pending_layers=0,
                collapsed_to_base=True,
                collapse_reason=collapse_reason,
                delta_live_records=len(delta_live),
                delta_tombstone_records=len(delta_tombstones),
            )

        meta, new_pointer = publish_delta_epoch_cas(
            store=self.store,
            version_tag=tag,
            delta_records=delta_records,
            delta_segment=delta_segment,
            expected_lock_version=expected_lock_version,
            note=note or f"tiered delta publish {batch.batch_id}",
        )
        merged_view = self.catalog.load_epoch_snapshot(meta.epoch_id)
        return TieredPublishOutcome(
            epoch=meta,
            pointer=new_pointer,
            batch=batch,
            merged_segment=merged_view.segment,
            delta_segment_digest=delta_segment.segment_digest,
            layer_kind="DELTA",
            pending_layers=pending_layers + 1,
            collapsed_to_base=False,
            collapse_reason=None,
            delta_live_records=len(delta_live),
            delta_tombstone_records=len(delta_tombstones),
        )

    def publish_payload(
        self,
        payload: dict[str, Any],
        *,
        version_tag: str | None = None,
        expected_lock_version: int | None = None,
        note: str = "",
    ) -> TieredPublishOutcome:
        if not isinstance(payload, dict):
            raise ValueError("delta payload must be a JSON object")
        batch_id = str(payload.get("batch_id") or "DELTA-ADHOC").strip()
        raw_events = payload.get("events")
        if not isinstance(raw_events, list):
            raise ValueError("delta payload must contain an 'events' list")
        tag = version_tag
        if tag is None and payload.get("version_tag"):
            tag = str(payload["version_tag"])
        final_note = note or str(payload.get("note") or "")
        exp_lock = expected_lock_version
        if exp_lock is None and payload.get("expected_lock_version") is not None:
            exp_lock = int(payload["expected_lock_version"])
        return self.publish_batch(
            batch_id=batch_id,
            raw_events=raw_events,
            version_tag=tag,
            expected_lock_version=exp_lock,
            note=final_note,
        )
