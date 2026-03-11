"""
OpenLex v3.2 - PG → SQLite 漏斗导出器 (@asset 编排层)
纯逻辑已在 data_forge.exporters.core 实现，此文件仅负责 Dagster 编排。

依赖顺序：
  mongo_to_pg_words → compute_cross_lingual_scores → seed_language_alphabets_to_pg
                                                          ↓
                                                   export_sqlite
"""

from pathlib import Path

from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue
from sqlalchemy.orm import Session

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.pg_resource import PostgresResource
from data_forge.exporters.core import export_to_sqlite

# 导出目录：与 data_lake 同级，在 data-forge 包内
_DATA_FORGE_ROOT = Path(__file__).resolve().parents[3]
_EXPORTS_DIR = _DATA_FORGE_ROOT / "exports"


@asset(
    group_name="exporters",
    description=(
        "PG 漏斗过滤 → SQLite 封卷。\n"
        "• 仅导出已挂载 Concepticon 概念的精选词汇\n"
        "• 应用 manual_overrides 补丁覆写目标字段\n"
        "• 构建 FTS5 全文搜索索引\n"
        "• 写入携带 version_id 的 openlex_{langs}.sqlite 文件，供 Wasm 引擎热重载"
    ),
    deps=[
        "mongo_to_pg_words",
        "compute_cross_lingual_scores",
        "seed_language_alphabets_to_pg",
    ],
)
def export_sqlite(
    context: AssetExecutionContext,
    pg: PostgresResource,
) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    active_lang_ids = [lc["lang_id"] for lc in active_langs]

    # 文件名携带语言列表，版本通过内嵌 version_id 追踪，文件名保持稳定以便热重载
    lang_suffix = "_".join(sorted(active_lang_ids))
    output_path = _EXPORTS_DIR / f"openlex_{lang_suffix}.sqlite"

    engine = pg.get_engine()
    with Session(engine) as session:
        result = export_to_sqlite(
            pg_session=session,
            output_path=output_path,
            active_lang_ids=active_lang_ids,
            log=context.log,
        )

    return MaterializeResult(
        metadata={
            "version_id": result["version_id"],
            "exported_at": result["exported_at"],
            "output_path": MetadataValue.path(result["output_path"]),
            "file_size_mb": MetadataValue.float(result["file_size_mb"]),
            "total_rows": MetadataValue.int(sum(result["row_counts"].values())),
            "row_counts": MetadataValue.json(result["row_counts"]),
        }
    )
