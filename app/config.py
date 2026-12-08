"""运行期配置。全部环境变量均带默认值，Docker Compose 里可覆盖。"""
from __future__ import annotations

import os
from dataclasses import dataclass


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(*names: str, default: int) -> int:
    """按候选环境变量名依次取正整数；都未设置时用 default。"""
    for name in names:
        raw = os.environ.get(name)
        if raw is None or raw.strip() == "":
            continue
        try:
            value = int(raw.strip())
        except ValueError as exc:
            raise ValueError(f"环境变量 {name} 必须是整数，实际为 {raw!r}") from exc
        if value < 1:
            raise ValueError(f"环境变量 {name} 必须为正整数，实际为 {raw!r}")
        return value
    return default


@dataclass(frozen=True)
class Settings:
    # 版本库根目录（底表、各版本目录、活动版本指针都在其下）
    store_root: str = os.environ.get("STORE_ROOT", "/data/store")
    # 慢读开关：为 true 时，每次“正文读取”前先睡眠 slow_read_seconds 秒
    slow_read_enabled: bool = _env_bool("SLOW_READ_ENABLED", False)
    # 每个行组正文读取前的睡眠秒数
    slow_read_seconds: float = float(os.environ.get("SLOW_READ_SECONDS", "1.5"))
    # 按行数分批读底表：每个 RecordBatch 最多多少行（行组内再切批）。
    # 查询接口也可用 batch_rows 查询参数按请求覆盖。
    query_batch_rows: int = _env_int(
        "QUERY_BATCH_ROWS",
        "QUERY_READ_BATCH_ROWS",
        "QUERY_BATCH_SIZE",
        "READ_BATCH_ROWS",
        "BATCH_ROWS",
        default=2000,
    )
    # 明细组装的本地暂存目录（本地临时盘）；留空则用系统临时目录（tempfile 默认）。
    # 每次查询在其下创建本次请求专属子目录，请求结束（含失败）后整体删除。
    query_tmp_dir: str = os.environ.get("QUERY_TMP_DIR", "")


settings = Settings()
