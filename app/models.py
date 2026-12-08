"""HTTP 接口的 Pydantic 模型。"""
from __future__ import annotations

from datetime import datetime
from typing import List, Literal, Optional

from pydantic import BaseModel, Field


# ---------- 发布增量事件 ----------

class CorrectionEvent(BaseModel):
    """机房更正事件：把 alarm_id 的有效机房改成 new_idc。"""

    kind: Literal["correction"] = "correction"
    alarm_id: str = Field(min_length=1)
    new_idc: str = Field(min_length=1)
    # 提交方认知中的原机房，仅用于审计；有效机房始终以底表 + 最后一次更正为准
    old_idc: Optional[str] = None
    event_seq: int = Field(ge=1)
    event_time: datetime


class WithdrawalEvent(BaseModel):
    """撤警事件：alarm_id 不再返回。"""

    kind: Literal["withdrawal"] = "withdrawal"
    alarm_id: str = Field(min_length=1)
    event_seq: int = Field(ge=1)
    event_time: datetime


class PublishRequest(BaseModel):
    version: str = Field(min_length=1, description="新版本号，如 v2；已存在则 409")
    parent_version: str = Field(min_length=1, description="所基于的已发布版本，如 v1")
    corrections: List[CorrectionEvent] = Field(default_factory=list)
    withdrawals: List[WithdrawalEvent] = Field(default_factory=list)


# ---------- 响应模型 ----------

class RowGroupRef(BaseModel):
    row_group: int
    idc: str
    rows: int


class RowBatchRef(BaseModel):
    """单个底表行组内实际切出的读取批次记账。"""

    row_group: int
    # 该行组按 batch_rows 切出的 RecordBatch 数
    batches: int
    # 这些批次覆盖的底表行数（行组总行数）
    rows: int


class ReadReport(BaseModel):
    # 实际读过正文（数据页）的行组；仅看统计值/页脚的行组不在其中
    body_read_row_groups: List[RowGroupRef]
    # 统计值判定不覆盖目标机房、最终也确实没读正文的行组（因增量移入而补读的不在内）
    stats_pruned_row_groups: List[RowGroupRef]
    # 统计值命中、计划读取的行组（body_read 的来源之一）
    stats_matched_row_groups: List[RowGroupRef]
    # 统计值原本排除、因增量移入而额外补读正文的行组
    extra_read_row_groups: List[RowGroupRef]
    slow_read_enabled: bool
    slow_read_seconds: float
    # —— 分批读取 + 临时盘归并排序记账（本次优化新增，均可选，兼容旧客户端）——
    # 本次请求实际使用的每批最大行数（请求参数覆盖 > 环境配置 QUERY_BATCH_ROWS）
    batch_rows: Optional[int] = None
    # 所有所需行组合计实际读取的 RecordBatch 数
    batches_read: Optional[int] = None
    # 逐行组的批次数 / 行数
    row_group_batches: List[RowBatchRef] = Field(default_factory=list)
    # 明细是否经本地临时盘 spill（当前管线恒为 true）
    spill_enabled: Optional[bool] = None
    # 写出的有序 run 文件数
    spill_runs: Optional[int] = None
    # 写入暂存盘的明细行数（等于最终返回 count）
    spill_rows: Optional[int] = None
    # 暂存 run 文件总字节数
    spill_bytes: Optional[int] = None
    # 全局排序键
    external_sort_key: Optional[str] = None
    # 请求结束时本次临时目录是否已成功清理
    temp_files_cleaned: Optional[bool] = None


class AlarmRow(BaseModel):
    alarm_id: str
    idc: str
    level: int
    occurred_at: datetime
    # 该行在底表中的原始机房（与 idc 不同说明经历过更正）
    base_idc: str
    source_row_group: int
    withdrawn: bool = False
    last_event_seq: Optional[int] = None
    last_event_kind: Optional[Literal["correction", "withdrawal"]] = None


class QueryResponse(BaseModel):
    idc: str
    version: str
    count: int
    alarms: List[AlarmRow]
    read_report: ReadReport


class VersionSummary(BaseModel):
    version: str
    parent_version: Optional[str]
    base_fingerprint: str
    corrections: int
    withdrawals: int
    created_at: datetime
    active: bool


class PublishResponse(BaseModel):
    version: str
    parent_version: Optional[str]
    # 发布过程中为校验增量、构建索引实际读过正文的底表行组
    body_read_row_groups: List[RowGroupRef]
    stats_pruned_row_groups: List[RowGroupRef]
    versions: List[VersionSummary]


class ActiveVersionResponse(BaseModel):
    active_version: Optional[str]
    versions: List[VersionSummary]


class SlowReadResponse(BaseModel):
    slow_read_enabled: bool
    slow_read_seconds: float
