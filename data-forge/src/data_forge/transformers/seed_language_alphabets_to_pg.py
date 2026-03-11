"""
OpenLex v3.2 - 语言字母表 & 等价输入映射 Seeder (@asset 编排层)
纯逻辑已迁移到 data_forge.alphabets.alphabet_extractor，此文件仅负责 Dagster 编排。

执行顺序:
  1. 从 kaikki_refine_{lang_id} 提取字母级词条（IPA + 音频）
  2. 与 patches/alphabets/{lang_id}.yaml fallback 合并
  3. 写入 language_alphabets（ON CONFLICT DO UPDATE 更新 phonetic/audio_url）
  4. 写入 language_equivalents（ON CONFLICT DO NOTHING 幂等）
  5. 回写 languages.keyboard_matrix（顺带联动）
"""
from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from data_forge.alphabets.alphabet_extractor import (
    extract_letters_from_kaikki,
    build_alphabet_entries,
    build_equivalents_entries,
    build_keyboard_matrix,
)
from openlex_core.models_pg import LanguageAlphabet, LanguageEquivalent, Language
from openlex_core.patches.loader import load_alphabet_stub, load_lang_equivalents


@asset(
    group_name="seeders",
    description=(
        "填充各语言字母表 (language_alphabets) 与输入等价映射 (language_equivalents)，"
        "并联动生成 languages.keyboard_matrix。"
        "数据来源: kaikki_refine_* (IPA/音频) + patches/alphabets/*.yaml (完整字母集)。"
    ),
    deps=["kaikki_refine_layer", "seed_languages_to_pg"],
)
def seed_language_alphabets_to_pg(
    context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource
) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    db = mongo.get_db()
    engine = pg.get_engine()

    # 一次性加载等价映射 YAML
    all_equivalents = load_lang_equivalents()

    # 检查 refine 层是否就绪
    available_cols = set(db.list_collection_names())

    total_alpha_inserted = 0
    total_equiv_inserted = 0
    stats_by_lang: dict[str, dict] = {}

    with Session(engine) as session:
        for lang_conf in active_langs:
            lang_id: str = lang_conf["lang_id"]
            tts_locale: str = lang_conf.get("tts_locale", "en-US")
            kaikki_lang_codes: list[str] = lang_conf.get("kaikki_lang_codes", [])

            # ── Step 1: 从 Kaikki refine 层提取字母词条 ────────────────────
            refine_col_name = f"kaikki_refine_{lang_id}"
            raw_col_name = f"kaikki_raw_{lang_id}"

            if refine_col_name in available_cols:
                source_col = db[refine_col_name]
                context.log.info(f"[{lang_id.upper()}] 使用 refine 层提取字母")
            elif raw_col_name in available_cols:
                source_col = db[raw_col_name]
                context.log.warning(f"[{lang_id.upper()}] refine 层不存在，回退到 raw 层")
            else:
                source_col = None
                context.log.warning(f"[{lang_id.upper()}] Kaikki 集合不存在，仅使用 YAML stub")

            kaikki_letters = (
                extract_letters_from_kaikki(
                    lang_id, source_col, kaikki_lang_codes, tts_locale, log=context.log
                )
                if source_col is not None else []
            )

            # ── Step 2: 加载 YAML stub 并合并 ──────────────────────────────
            stub_letters = load_alphabet_stub(lang_id)
            if not stub_letters:
                context.log.warning(
                    f"[{lang_id.upper()}] 未找到 patches/alphabets/{lang_id}.yaml，"
                    f"字母表仅依赖 Kaikki 提取结果（可能不完整）"
                )

            alphabet_rows = build_alphabet_entries(
                lang_id, tts_locale, kaikki_letters, stub_letters, log=context.log
            )

            # ── Step 3: 写入 language_alphabets ────────────────────────────
            alpha_inserted = 0
            if alphabet_rows:
                stmt = pg_insert(LanguageAlphabet).values(alphabet_rows)
                # ON CONFLICT UPDATE: 用新数据覆盖 phonetic 和 audio_url（保留 is_vowel/uppercase）
                stmt = stmt.on_conflict_do_update(
                    index_elements=["lang_id", "char"],
                    set_={
                        "phonetic": stmt.excluded.phonetic,
                        "audio_url": stmt.excluded.audio_url,
                    },
                )
                result = session.execute(stmt)
                alpha_inserted = result.rowcount if result.rowcount >= 0 else len(alphabet_rows)
                total_alpha_inserted += alpha_inserted

            # ── Step 4: 写入 language_equivalents ──────────────────────────
            equiv_raw = all_equivalents.get(lang_id, [])
            equiv_rows = build_equivalents_entries(lang_id, equiv_raw)
            equiv_inserted = 0
            if equiv_rows:
                stmt_eq = (
                    pg_insert(LanguageEquivalent)
                    .values(equiv_rows)
                    .on_conflict_do_nothing(index_elements=["lang_id", "from_char"])
                )
                result_eq = session.execute(stmt_eq)
                equiv_inserted = result_eq.rowcount if result_eq.rowcount >= 0 else len(equiv_rows)
                total_equiv_inserted += equiv_inserted

            # ── Step 5: 联动更新 languages.keyboard_matrix ─────────────────
            if alphabet_rows:
                keyboard_matrix = build_keyboard_matrix(alphabet_rows)
                session.execute(
                    pg_insert(Language.__table__)
                    .values(
                        id=lang_id,
                        keyboard_matrix=keyboard_matrix,
                        # 以下字段提供默认值（ON CONFLICT 时不覆盖已有值）
                        native_name=lang_conf.get("native_name", lang_id),
                        direction=lang_conf.get("direction", "ltr"),
                        word_boundaries=lang_conf.get("word_boundaries", "space"),
                    )
                    .on_conflict_do_update(
                        index_elements=["id"],
                        set_={"keyboard_matrix": keyboard_matrix},
                    )
                )

            stats_by_lang[lang_id] = {
                "alphabet_rows": len(alphabet_rows),
                "kaikki_letters": len(kaikki_letters),
                "stub_letters": len(stub_letters),
                "equivalents": equiv_inserted,
            }
            context.log.info(
                f"[{lang_id.upper()}] 字母表 {len(alphabet_rows)} 条 "
                f"(Kaikki:{len(kaikki_letters)} + stub:{len(stub_letters)})，"
                f"等价映射 {equiv_inserted} 条"
            )

        session.commit()

    return MaterializeResult(
        metadata={
            "total_alphabet_rows": MetadataValue.int(total_alpha_inserted),
            "total_equivalents": MetadataValue.int(total_equiv_inserted),
            "by_lang": MetadataValue.json(stats_by_lang),
        }
    )
