"""
OpenLex v3.2 - 数字概念词形种子器 (@asset 轻量编排层)

对 Concepticon 中所有复合数词概念（THIRTY TWO / ONE THOUSAND 等），
程序化生成各激活语言的数词词形，写入 concepticon_raw_mappings (priority=50)。

依赖链：seed_concepticon_mappings_to_pg（确保 Concept 表已播种）
不依赖 kaikki_to_mongo（纯算法构造，无需 kaikki 数据）。
"""
from sqlalchemy import select
from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue
from pydantic import ValidationError

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.pg_resource import PostgresResource
from data_forge.kaikki.number_generator import is_number_gloss, parse_number_gloss, generate_number_word
from openlex_core.models_pg import Concept, ConcepticonRawMapping
from openlex_core.models_pydantic import ConcepticonRawMappingSchema

_NUMBER_PRIORITY = 50  # Tier-2.5：高于 miner(10)，低于 TSV seeder(100)
_BATCH_SIZE = 500


@asset(
    group_name="seeders",
    description=(
        "程序化生成复合数词概念（THIRTY TWO 等）的多语言词形，"
        "写入 concepticon_raw_mappings (priority=50)。"
        "覆盖 Kaikki 翻译表不收录复合数词的缺口。"
    ),
    deps=["seed_concepticon_mappings_to_pg"],
)
def seed_number_concepts_to_pg(
    context: AssetExecutionContext, pg: PostgresResource
) -> MaterializeResult:
    engine = pg.get_engine()
    active_langs = load_active_sprint_languages()
    target_lang_ids = [lc["lang_id"] for lc in active_langs if lc["lang_id"] != "eng"]

    with Session(engine) as session:
        # 加载所有 Concept，筛出复合数词
        all_concepts = session.execute(
            select(Concept.id, Concept.gloss).where(Concept.gloss.isnot(None))
        ).all()

    number_concepts: list[tuple[str, str, int]] = []  # (id, gloss, value)
    for cid, gloss in all_concepts:
        if is_number_gloss(gloss):
            val = parse_number_gloss(gloss)
            if val is not None:
                number_concepts.append((cid, gloss, val))

    context.log.info(f"📊 识别到 {len(number_concepts)} 个复合数词概念")

    total_written = 0
    lang_stats: dict[str, int] = {lid: 0 for lid in target_lang_ids}
    failed_parse: int = 0

    batches: dict = {}

    for cid, gloss, value in number_concepts:
        for lang_id in target_lang_ids:
            word_form = generate_number_word(value, lang_id)
            if not word_form:
                failed_parse += 1
                continue
            try:
                valid = ConcepticonRawMappingSchema.model_validate({
                    "concept_id": cid,
                    "lang_id": lang_id,
                    "word_form": word_form,
                    "priority": _NUMBER_PRIORITY,
                })
                key = (cid, lang_id, word_form)
                batches[key] = valid.model_dump()
                lang_stats[lang_id] = lang_stats.get(lang_id, 0) + 1
            except ValidationError:
                failed_parse += 1
                continue

            if len(batches) >= _BATCH_SIZE:
                _flush(session, batches)
                total_written += len(batches)
                batches.clear()

    if batches:
        with Session(engine) as session:
            _flush(session, batches)
        total_written += len(batches)
        batches.clear()

    context.log.info(
        f"✅ 数字种子器完成：写入 {total_written} 条映射 | "
        f"失败 {failed_parse} 条"
    )

    return MaterializeResult(
        metadata={
            "number_concepts_found": MetadataValue.int(len(number_concepts)),
            "total_written": MetadataValue.int(total_written),
            "failed": MetadataValue.int(failed_parse),
            **{f"lang_{lid}": MetadataValue.int(n) for lid, n in lang_stats.items()},
        }
    )


def _flush(session: Session, batches: dict) -> None:
    stmt = pg_insert(ConcepticonRawMapping).values(list(batches.values()))
    stmt = stmt.on_conflict_do_update(
        index_elements=["concept_id", "lang_id", "word_form"],
        set_={"priority": stmt.excluded.priority},
    )
    session.execute(stmt)
    session.commit()
