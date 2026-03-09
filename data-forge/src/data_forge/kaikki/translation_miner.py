"""
Kaikki 翻译挖掘纯逻辑。无 Dagster 依赖，可独立单测。

公开 API:
    normalize_iso_to_active(iso_lang_id, active_langs) -> str | None
    mine_translations(source_col, session, active_langs, log=None) -> int
"""
import opencc
from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from pydantic import ValidationError

from langcode_turner import langcode_turner
from openlex_core.models_pg import Concept, ConcepticonRawMapping
from openlex_core.models_pydantic import ConcepticonRawMappingSchema

# 宏语言归一化表：Kaikki 中出现的方言/细分代码 → languages.yaml 中激活的宏语言代码
_MACRO_LANG_MAP: dict[str, str] = {
    "cmn": "zho",  # 普通话 → 中文
    "yue": "zho",  # 粤语 → 中文
    "wuu": "zho",  # 吴语 → 中文
    "nan": "zho",  # 闽南语 → 中文
    "hak": "zho",  # 客家语 → 中文
    "nbr": "por",  # 巴西葡语 → 葡语
    "pes": "fas",  # 波斯语 → 波斯语宏语言
    "prs": "fas",  # 达里语 → 波斯语宏语言
    "zsm": "msa",  # 标准马来语 → 马来语
}

_t2s = opencc.OpenCC("t2s")
_s2t = opencc.OpenCC("s2t")


def normalize_iso_to_active(iso_lang_id: str, active_langs: set[str]) -> str | None:
    """
    将 ISO 639-3 代码归一化为 active_langs 中的 lang_id。
    若无法归一化（语言不在激活集中），返回 None。
    """
    if iso_lang_id in active_langs:
        return iso_lang_id
    macro = _MACRO_LANG_MAP.get(iso_lang_id)
    if macro and macro in active_langs:
        return macro
    return None


def mine_translations(
    source_col, session: Session, active_langs: set[str], log=None
) -> int:
    """
    从英文 Kaikki MongoDB 集合挖掘 translations 数组，
    写入 concepticon_raw_mappings（priority=10）。

    中文词形自动进行简繁体双向展开。
    内存去重 + 3000 条/批写入。

    Returns:
        写入的映射总数
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    concepts = session.query(Concept).all()
    concept_map = {c.gloss.lower(): c.id for c in concepts}

    total_mined = 0
    batches: dict = {}  # (concept_id, lang_id, word_form) → model_dump dict

    cursor = source_col.find(
        {"translations": {"$exists": True, "$ne": []}},
        no_cursor_timeout=True,
        batch_size=2000,
    )
    try:
        for doc in cursor:
            lemma = doc.get("word")
            if not lemma:
                continue

            matched_concept_id = concept_map.get(lemma.lower())
            if not matched_concept_id:
                continue

            for trans in doc.get("translations", []):
                raw_code = trans.get("code")
                word_form = trans.get("word")
                if not raw_code or not word_form:
                    continue

                try:
                    iso_id = langcode_turner(raw_code).iso_639_3
                except Exception:
                    continue

                normalized = normalize_iso_to_active(iso_id, active_langs)
                if normalized is None:
                    continue

                # 中文词形简繁体双向展开
                forms: set[str] = {word_form}
                if normalized == "zho":
                    forms.add(_t2s.convert(word_form))
                    forms.add(_s2t.convert(word_form))

                for wf in forms:
                    if not wf:
                        continue
                    try:
                        valid = ConcepticonRawMappingSchema.model_validate({
                            "concept_id": matched_concept_id,
                            "lang_id": normalized,
                            "word_form": wf,
                            "priority": 10,
                        })
                        batches[(matched_concept_id, normalized, wf)] = valid.model_dump()
                    except ValidationError:
                        continue

            if len(batches) >= 3000:
                _flush_mappings(session, batches)
                total_mined += len(batches)
                _log(f"⏳ 已挖掘 {total_mined:,} 条跨语言映射...")
                batches.clear()

        if batches:
            _flush_mappings(session, batches)
            total_mined += len(batches)

    finally:
        cursor.close()

    return total_mined


def _flush_mappings(session: Session, batches: dict) -> None:
    """将内存中的映射批量写入 PG，发生冲突时更新 priority。"""
    stmt = pg_insert(ConcepticonRawMapping).values(list(batches.values()))
    stmt = stmt.on_conflict_do_update(
        index_elements=["concept_id", "lang_id", "word_form"],
        set_={"priority": stmt.excluded.priority},
    )
    session.execute(stmt)
    session.commit()
