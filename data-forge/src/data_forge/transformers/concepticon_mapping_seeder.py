"""
OpenLex v3.2 - Concepticon Official Mapping Seeder (Tier 1 权威词形锚点)
架构师防线：
1. 读取 concepticon-data/mappings/map-{lang}.tsv，这是 Concepticon 社区人工验证的最高权威词形。
2. 每个概念按内部 priority 降序取 Top 2 词形，确保只引入最权威的映射。
3. 以 priority=100 写入 concepticon_raw_mappings，覆盖 Kaikki 桥接(priority=10)。
4. 对中文系语言自动执行简繁体双向展开，提升覆盖率。
"""

import csv
from pathlib import Path
from collections import defaultdict
from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue
from pydantic import ValidationError

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.pg_resource import PostgresResource
from openlex_core.models_pg import Concept, ConcepticonRawMapping
from openlex_core.models_pydantic import ConcepticonRawMappingSchema
from langcode_turner import langcode_turner

MAPPINGS_DIR = Path(__file__).resolve().parents[4] / "concepticon-data" / "mappings"

# Concepticon TSV 中表示「无词形」的占位符，应跳过不入库
_NULL_WORD_FORMS: frozenset[str] = frozenset({
    "na", "nan", "n/a", "none", "-", "–", "—", "?", "??",
})

TOP_N = 5

# 中文系语言，需要执行简繁体双向展开
ZHO_LANG_IDS = {"zho", "cmn", "yue", "wuu"}


def _clean_word_form(raw_form: str) -> str:
    """
    从官方 mapping 的 GLOSS 字段后半部提取纯净词形。
    Concepticon 注释格式为 "词形(上下文注释)"，直接截断第一个括号前的内容即可。
    例：'上(桌子~)' → '上'，'痛(头~) ((伤口)~)' → '痛'
    """
    # 找到第一个括号（半角或全角）的位置，截断
    for bracket in ('(', '（'):
        idx = raw_form.find(bracket)
        if idx > 0:
            return raw_form[:idx].strip()
    # 无括号时直接去除首尾空白和 ~ 符号残留
    return raw_form.strip()


def _build_iso3_to_file_map() -> dict[str, Path]:
    """
    扫描 mappings 目录，建立 ISO 639-3 → TSV文件路径 的映射。
    文件名格式为 map-{iso639-1}.tsv，通过 langcode_turner 转为 ISO 639-3。
    """
    result: dict[str, Path] = {}
    for tsv_file in MAPPINGS_DIR.glob("map-*.tsv"):
        iso1_code = tsv_file.stem.replace("map-", "")  # 如 "zh"、"en"
        try:
            iso3 = langcode_turner(iso1_code).iso_639_3
            result[iso3] = tsv_file
        except Exception:
            continue
    return result


def _parse_mapping_file(tsv_path: Path, lang_id: str) -> list[dict]:
    """
    解析单个 map-{lang}.tsv，按 priority 降序取每个概念的 Top N 词形。
    返回已验证的 ConcepticonRawMappingSchema.model_dump() 列表。
    """
    # 按 concept_id 聚合 (priority, word_form) 列表
    concept_entries: dict[str, list[tuple[int, str]]] = defaultdict(list)

    with open(tsv_path, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f, delimiter='\t')
        for row in reader:
            raw_id = row.get("ID", "").strip()
            gloss_field = row.get("GLOSS", "")

            if not raw_id or "///" not in gloss_field:
                continue

            raw_word_form = gloss_field.split("///", 1)[1]
            word_form = _clean_word_form(raw_word_form)
            if not word_form or word_form.strip().lower() in _NULL_WORD_FORMS:
                continue

            try:
                priority = int(row.get("PRIORITY", "1").strip())
            except ValueError:
                priority = 1

            concept_entries[f"CICON_{raw_id}"].append((priority, word_form))

    results = []
    # 对中文系语言引入简繁体转换器
    t2s_converter = s2t_converter = None
    if lang_id in ZHO_LANG_IDS:
        try:
            import opencc
            t2s_converter = opencc.OpenCC('t2s')
            s2t_converter = opencc.OpenCC('s2t')
        except ImportError:
            pass  # opencc 未安装时不展开，不阻断主流程

    for concept_id, entries in concept_entries.items():
        # 按 priority 降序，取 Top N，同时去重
        top_entries = sorted(entries, key=lambda x: x[0], reverse=True)[:TOP_N]
        seen_forms: set[str] = set()

        for _, word_form in top_entries:
            # 需要插入的词形集合（含简繁体展开）
            word_forms_to_insert: set[str] = {word_form}
            if t2s_converter and s2t_converter:
                word_forms_to_insert.add(t2s_converter.convert(word_form))
                word_forms_to_insert.add(s2t_converter.convert(word_form))

            for wf in word_forms_to_insert:
                wf = wf.strip()
                if not wf or wf.lower() in seen_forms or wf.lower() in _NULL_WORD_FORMS:
                    continue
                seen_forms.add(wf.lower())

                try:
                    validated = ConcepticonRawMappingSchema.model_validate({
                        "concept_id": concept_id,
                        "lang_id": lang_id,
                        "word_form": wf,
                        "priority": 100  # Tier 1 最高权威
                    })
                    results.append(validated.model_dump())
                except ValidationError:
                    continue

    return results


@asset(
    group_name="seeders",
    description="从 Concepticon 官方 mappings TSV 提取最高优先级词形，以 priority=100 锚定 concepticon_raw_mappings",
    deps=["seed_concepticon_to_pg", "seed_languages_to_pg"]
)
def seed_concepticon_mappings_to_pg(
    context: AssetExecutionContext,
    pg: PostgresResource
) -> MaterializeResult:

    active_langs = {l["lang_id"] for l in load_active_sprint_languages()}
    iso3_to_file = _build_iso3_to_file_map()
    engine = pg.get_engine()

    stats: dict[str, int] = {}
    all_data: list[dict] = []

    for lang_id in sorted(active_langs):
        tsv_path = iso3_to_file.get(lang_id)
        if not tsv_path:
            context.log.warning(
                f"⚠️ [{lang_id.upper()}] 在 Concepticon mappings 中无官方词形文件，"
                f"将完全依赖 Kaikki 翻译桥接 (Tier 2)。"
            )
            stats[lang_id] = 0
            continue

        context.log.info(f"📖 [{lang_id.upper()}] 正在解析官方映射文件: {tsv_path.name}")
        lang_data = _parse_mapping_file(tsv_path, lang_id)
        all_data.extend(lang_data)
        stats[lang_id] = len(lang_data)
        context.log.info(f"✅ [{lang_id.upper()}] 提取了 {len(lang_data)} 条 Tier-1 官方锚点。")

    inserted = 0
    if all_data:
        with Session(engine) as session:
            # 架构师防线：先加载 DB 中实际存在的 concept_id 集合
            # map-*.tsv 可能引用极少数未通过 Pydantic 校验的概念（如 gloss 为空），
            # 这些概念不在 concepts 表中，直接插入会触发外键违反导致整批回滚。
            existing_concept_ids: set[str] = {
                row[0] for row in session.query(Concept.id).all()
            }
            before_filter = len(all_data)
            all_data = [
                d for d in all_data
                if d["concept_id"] in existing_concept_ids
            ]
            filtered_out = before_filter - len(all_data)
            if filtered_out > 0:
                context.log.warning(
                    f"⚠️ 过滤掉 {filtered_out} 条映射（concept_id 在 concepts 表中不存在，"
                    f"通常是因概念被 Pydantic 校验拒绝）。"
                )

            # ON CONFLICT DO UPDATE：若重复则用更高 priority 覆盖（官方永远胜出）
            stmt = pg_insert(ConcepticonRawMapping).values(all_data)
            stmt = stmt.on_conflict_do_update(
                index_elements=['concept_id', 'lang_id', 'word_form'],
                set_={'priority': stmt.excluded.priority}
            )
            result = session.execute(stmt)
            session.commit()
            inserted = result.rowcount if result.rowcount >= 0 else len(all_data)

    context.log.info(
        f"🎉 Concepticon 官方词形锚点种植完毕！共写入 {inserted} 条 Tier-1 映射。统计: {stats}"
    )
    return MaterializeResult(
        metadata={
            "inserted_mappings": inserted,
            "per_language_stats": MetadataValue.json(stats)
        }
    )
