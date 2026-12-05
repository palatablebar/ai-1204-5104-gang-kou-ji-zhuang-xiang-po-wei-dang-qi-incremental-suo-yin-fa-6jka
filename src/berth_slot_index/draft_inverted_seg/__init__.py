"""M2: 水深/岸桥/冷箱插口倒排索引段构建与确定性哈希标识。"""

from .contracts import (
    InvertedSegmentSnapshot,
    PostingEntry,
    SegmentBuildReport,
    SegmentDiffSummary,
)
from .posting_builder import merge_segment_layers
from .service import DraftInvertedSegService

__all__ = [
    "DraftInvertedSegService",
    "InvertedSegmentSnapshot",
    "PostingEntry",
    "SegmentBuildReport",
    "SegmentDiffSummary",
    "merge_segment_layers",
]
