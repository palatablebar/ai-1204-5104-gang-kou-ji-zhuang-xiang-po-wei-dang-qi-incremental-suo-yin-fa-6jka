"""M3 分层增量段链引擎：DELTA 世代链回溯、逻辑整段物化与增量发布事务。

分层设计（TRAP-61 / TRAP-62）：
- BASE 世代自包含全量泊位记录与整段倒排（写放大但可独立物化）；
- DELTA 世代仅落本层增量记录（存活 upsert + 撤船墓碑）与增量倒排段，
  通过 parent_epoch_id 挂接到最近 BASE 世代，压住发版写放大；
- 读取时沿链回溯并合并各层段，物化出与整段整理后数值等价的逻辑整段视图。
"""

from __future__ import annotations

import json
import sqlite3
from typing import Iterable, NamedTuple

from berth_slot_index.core.quay_wal_store import QuayWalStore, utc_now_iso
from berth_slot_index.draft_inverted_seg import merge_segment_layers
from berth_slot_index.draft_inverted_seg.contracts import InvertedSegmentSnapshot
from berth_slot_index.vessel_delta_ingest.contracts import BerthSlotSpec
from .contracts import (
    ActiveEpochPointer,
    EpochConflictError,
    EpochMetadata,
    EpochNotFoundError,
    EpochSnapshot,
)


def row_to_metadata(row: sqlite3.Row) -> EpochMetadata:
    return EpochMetadata(
        epoch_id=int(row["epoch_id"]),
        version_tag=str(row["version_tag"]),
        parent_epoch_id=int(row["parent_epoch_id"]) if row["parent_epoch_id"] is not None else None,
        status=str(row["status"]),
        slot_count=int(row["slot_count"]),
        tombstone_count=int(row["tombstone_count"]),
        segment_digest=str(row["segment_digest"]),
        created_utc=str(row["created_utc"]),
        note=str(row["note"]),
        layer_kind=str(row["layer_kind"]) if "layer_kind" in row.keys() else "BASE",
    )


def row_to_slot(row: sqlite3.Row) -> BerthSlotSpec:
    tags = tuple(json.loads(str(row["cargo_tags_json"])))
    return BerthSlotSpec(
        slot_key=str(row["slot_key"]),
        quay_code=str(row["quay_code"]),
        berth_no=str(row["berth_no"]),
        vessel_imo=str(row["vessel_imo"]),
        voyage_code=str(row["voyage_code"]),
        start_ts_utc=str(row["start_ts_utc"]),
        end_ts_utc=str(row["end_ts_utc"]),
        draft_depth_m=float(row["draft_depth_m"]),
        crane_count=int(row["crane_count"]),
        reefer_plugs=int(row["reefer_plugs"]),
        cargo_tags=tags,
        is_tombstone=bool(int(row["is_tombstone"])),
    )


class ChainLevel(NamedTuple):
    """分层链上的单层：世代元数据 + 本层泊位记录 + 本层倒排段。"""

    metadata: EpochMetadata
    records: tuple[BerthSlotSpec, ...]
    segment: InvertedSegmentSnapshot


def _read_level(conn: sqlite3.Connection, epoch_id: int) -> ChainLevel:
    meta_row = conn.execute(
        "SELECT * FROM index_epochs WHERE epoch_id = ?",
        (epoch_id,),
    ).fetchone()
    if meta_row is None:
        raise EpochNotFoundError(f"epoch {epoch_id} not found")

    seg_row = conn.execute(
        "SELECT posting_json, stats_json FROM inverted_segment_blobs WHERE epoch_id = ?",
        (epoch_id,),
    ).fetchone()
    if seg_row is None:
        raise EpochNotFoundError(f"inverted segment missing for epoch {epoch_id}")

    slot_rows = conn.execute(
        """
        SELECT * FROM berth_slot_records
        WHERE epoch_id = ?
        ORDER BY quay_code, berth_no, start_ts_utc, slot_key
        """,
        (epoch_id,),
    ).fetchall()

    segment = InvertedSegmentSnapshot.from_storage_dicts(
        posting_payload=json.loads(str(seg_row["posting_json"])),
        stats_payload=json.loads(str(seg_row["stats_json"])),
    )
    return ChainLevel(
        metadata=row_to_metadata(meta_row),
        records=tuple(row_to_slot(row) for row in slot_rows),
        segment=segment,
    )


def read_epoch_chain(conn: sqlite3.Connection, epoch_id: int) -> list[ChainLevel]:
    """沿 parent 链回溯至最近 BASE 世代，返回 oldest -> newest 的分层序列。"""
    levels: list[ChainLevel] = []
    seen: set[int] = set()
    cursor = epoch_id
    while True:
        if cursor in seen:
            raise EpochNotFoundError(f"delta chain cycle detected at epoch {cursor}")
        seen.add(cursor)
        level = _read_level(conn, cursor)
        levels.append(level)
        if level.metadata.layer_kind != "DELTA":
            break
        parent_id = level.metadata.parent_epoch_id
        if parent_id is None:
            raise EpochNotFoundError(
                f"delta epoch {cursor} has no parent base epoch"
            )
        cursor = parent_id
    levels.reverse()
    return levels


def merge_chain_levels(levels: list[ChainLevel]) -> EpochSnapshot:
    """把分层链（oldest -> newest）物化为逻辑整段快照（新层遮蔽旧层，墓碑不外泄）。"""
    if not levels:
        raise EpochNotFoundError("cannot materialize empty epoch chain")
    merged_records: dict[str, BerthSlotSpec] = {}
    for level in levels:
        for record in level.records:
            merged_records[record.slot_key] = record
    live_keys = {key for key, rec in merged_records.items() if not rec.is_tombstone}
    merged_segment = merge_segment_layers(
        layers=[level.segment for level in levels],
        live_slot_keys=live_keys,
        built_utc=levels[-1].segment.built_utc,
    )
    slots = tuple(
        sorted(
            merged_records.values(),
            key=lambda s: (s.quay_code, s.berth_no, s.start_ts_utc, s.slot_key),
        )
    )
    return EpochSnapshot(
        metadata=levels[-1].metadata,
        slots=slots,
        segment=merged_segment,
    )


def materialize_epoch_view(store: QuayWalStore, epoch_id: int) -> EpochSnapshot:
    """读取并物化任意世代（BASE 直接读取，DELTA 沿链合并）为逻辑整段快照。"""
    with store.read_connection() as conn:
        levels = read_epoch_chain(conn, epoch_id)
    return merge_chain_levels(levels)


def count_pending_layers(conn: sqlite3.Connection, epoch_id: int) -> int:
    """统计自 epoch_id 向上连续的 DELTA 层数（不含最近 BASE 世代）。"""
    count = 0
    seen: set[int] = set()
    cursor = epoch_id
    while cursor not in seen:
        seen.add(cursor)
        row = conn.execute(
            "SELECT layer_kind, parent_epoch_id FROM index_epochs WHERE epoch_id = ?",
            (cursor,),
        ).fetchone()
        if row is None:
            break
        if str(row["layer_kind"]) != "DELTA":
            break
        count += 1
        parent_id = row["parent_epoch_id"]
        if parent_id is None:
            break
        cursor = int(parent_id)
    return count


def publish_delta_epoch_cas(
    store: QuayWalStore,
    version_tag: str,
    delta_records: Iterable[BerthSlotSpec],
    delta_segment: InvertedSegmentSnapshot,
    expected_lock_version: int | None = None,
    note: str = "",
) -> tuple[EpochMetadata, ActiveEpochPointer]:
    """在 SQLite WAL 独占写事务中原子发布分层 DELTA 世代（TRAP-26 & TRAP-61）。

    仅落本层增量泊位记录与增量倒排段（写放大受控）；世代元数据登记的是
    物化整段视图的存活/墓碑计数与合并段摘要，保证检索与重放对账口径一致。
    """
    record_list = sorted(list(delta_records), key=lambda s: s.slot_key)
    now_utc = utc_now_iso()
    posting_payload, stats_payload = delta_segment.to_storage_dicts()
    posting_json = json.dumps(posting_payload, ensure_ascii=False, sort_keys=True)
    stats_json = json.dumps(stats_payload, ensure_ascii=False, sort_keys=True)

    with store.write_transaction() as conn:
        ptr_row = conn.execute(
            "SELECT active_epoch_id, lock_version FROM active_pointer WHERE singleton_id = 1"
        ).fetchone()
        if ptr_row is None:
            raise EpochNotFoundError(
                "delta publish requires an existing base epoch; publish a base epoch first"
            )

        parent_epoch_id = int(ptr_row["active_epoch_id"])
        current_lock = int(ptr_row["lock_version"])
        if expected_lock_version is not None and expected_lock_version != current_lock:
            raise EpochConflictError(
                f"CAS optimistic lock rejected: expected lock_version={expected_lock_version}, actual={current_lock}",
                expected_lock_version=expected_lock_version,
                actual_lock_version=current_lock,
            )
        new_lock_version = current_lock + 1

        # 写事务内沿链物化父代视图并套用本层增量，重算整段统计与确定性摘要
        chain = read_epoch_chain(conn, parent_epoch_id)
        merged_records: dict[str, BerthSlotSpec] = {}
        for level in chain:
            for record in level.records:
                merged_records[record.slot_key] = record
        for record in record_list:
            merged_records[record.slot_key] = record
        live_keys = {key for key, rec in merged_records.items() if not rec.is_tombstone}
        merged_segment = merge_segment_layers(
            layers=[level.segment for level in chain] + [delta_segment],
            live_slot_keys=live_keys,
            built_utc=delta_segment.built_utc,
        )
        live_count = len(live_keys)
        tomb_count = len(merged_records) - live_count

        try:
            cur = conn.execute(
                """
                INSERT INTO index_epochs (
                    version_tag, parent_epoch_id, status, slot_count,
                    tombstone_count, segment_digest, layer_kind, created_utc, note
                ) VALUES (?, ?, ?, ?, ?, ?, 'DELTA', ?, ?)
                """,
                (
                    version_tag,
                    parent_epoch_id,
                    "ACTIVE",
                    live_count,
                    tomb_count,
                    merged_segment.segment_digest,
                    now_utc,
                    note,
                ),
            )
        except sqlite3.IntegrityError as exc:
            raise EpochConflictError(f"duplicate version_tag {version_tag!r}: {exc}") from exc

        new_epoch_id = int(cur.lastrowid)

        if record_list:
            conn.executemany(
                """
                INSERT INTO berth_slot_records (
                    epoch_id, slot_key, quay_code, berth_no, vessel_imo, voyage_code,
                    start_ts_utc, end_ts_utc, draft_depth_m, crane_count, reefer_plugs,
                    cargo_tags_json, is_tombstone
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        new_epoch_id,
                        slot.slot_key,
                        slot.quay_code,
                        slot.berth_no,
                        slot.vessel_imo,
                        slot.voyage_code,
                        slot.start_ts_utc,
                        slot.end_ts_utc,
                        slot.draft_depth_m,
                        slot.crane_count,
                        slot.reefer_plugs,
                        json.dumps(list(slot.cargo_tags), ensure_ascii=False),
                        1 if slot.is_tombstone else 0,
                    )
                    for slot in record_list
                ],
            )

        conn.execute(
            """
            INSERT INTO inverted_segment_blobs (
                epoch_id, segment_digest, posting_json, stats_json, built_utc
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (new_epoch_id, delta_segment.segment_digest, posting_json, stats_json, delta_segment.built_utc),
        )

        updated = conn.execute(
            """
            UPDATE active_pointer
            SET active_epoch_id = ?, lock_version = ?, updated_utc = ?
            WHERE singleton_id = 1 AND lock_version = ?
            """,
            (new_epoch_id, new_lock_version, now_utc, current_lock),
        )
        if updated.rowcount != 1:
            raise EpochConflictError(
                "CAS active_pointer update affected 0 rows",
                expected_lock_version=current_lock,
            )
        conn.execute(
            "UPDATE index_epochs SET status = 'SUPERSEDED' WHERE epoch_id = ? AND status = 'ACTIVE'",
            (parent_epoch_id,),
        )

        meta_row = conn.execute(
            "SELECT * FROM index_epochs WHERE epoch_id = ?",
            (new_epoch_id,),
        ).fetchone()
        assert meta_row is not None

    return (
        row_to_metadata(meta_row),
        ActiveEpochPointer(
            active_epoch_id=new_epoch_id,
            lock_version=new_lock_version,
            updated_utc=now_utc,
        ),
    )
