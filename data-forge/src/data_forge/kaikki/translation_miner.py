"""
Kaikki 翻译挖掘纯逻辑。无 Dagster 依赖，可独立单测。

公开 API:
    normalize_iso_to_active(iso_lang_id, active_langs) -> str | None
    mine_translations(source_col, session, active_langs, log=None) -> int
"""
import re
import opencc
import unicodedata
from sqlalchemy import select
from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from pydantic import ValidationError

from langcode_turner import langcode_turner
from openlex_core.models_pg import ConcepticonRawMapping, Concept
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


def _strip_combining(text: str) -> str:
    """去掉 Unicode 组合重音标记（Mn 类），如 'аку\u0301ла' → 'акула'。"""
    return "".join(
        c for c in unicodedata.normalize("NFD", text)
        if unicodedata.category(c) != "Mn"
    )


def _expand_trans_word(word_form: str, lang_id: str) -> set[str]:
    """
    将 Kaikki translations.word 展开为可直接用于匹配的规范词形集合。

    处理两类系统性脏数据:
    1. 繁/简斜杠格式: '鯊魚 /鲨鱼' → {'鯊魚', '鲨鱼'}（中文系语言）
    2. 组合重音标记: 'аку\u0301ла' → 'акула'（俄语等）
    """
    # Step1: 去掉 ' /xxx' 格式的斜杠分隔同义词，展开为多个词形
    if " /" in word_form or "/ " in word_form:
        # Kaikki 格式: 'Traditional /Simplified' 或 'word1 / word2'
        raw_parts = [p.strip() for p in word_form.split("/") if p.strip()]
    else:
        raw_parts = [word_form]

    result: set[str] = set()
    for part in raw_parts:
        # Step2: 去掉组合重音
        stripped = _strip_combining(part).strip()
        if stripped:
            result.add(stripped)
        # 同时保留原始形式，以防 kaikki 中就有带重音的词
        if part.strip():
            result.add(part.strip())

    # Step3: 中文系语言额外做简繁体展开
    if lang_id == "zho" and result:
        extra: set[str] = set()
        for wf in result:
            extra.add(_t2s.convert(wf))
            extra.add(_s2t.convert(wf))
        result |= extra

    return {w for w in result if w}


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


def _iter_translations(doc: dict):
    """
    从 Kaikki 词条中迭代所有翻译项。

    Kaikki 的翻译存放在两个路径：
    1. doc["translations"]            —— 部分词条在顶层（较少见）
    2. doc["senses"][i]["translations"] —— 多数词条在各义项内（更常见，如 firewood）

    两路径均需遍历，避免遗漏。
    """
    yield from doc.get("translations") or []
    for sense in doc.get("senses") or []:
        yield from sense.get("translations") or []


def mine_translations(
    source_col, session: Session, active_langs: set[str], log=None
) -> int:
    """
    从英文 Kaikki MongoDB 集合挖掘翻译，写入 concepticon_raw_mappings（priority=10）。

    翻译来源：
    - doc["translations"]（顶层）
    - doc["senses"][i]["translations"]（义项内，Kaikki 主要路径）

    中文词形自动进行简繁体双向展开 + 重音标记剥离。
    内存去重 + 3000 条/批写入。

    concept_map 使用 CRM 词形映射（而非 gloss 匹配），支持多义词：
    英文 "fat" → [CICON_1279(ADJ), CICON_2095(NOUN), ...]，按词条 POS 过滤后
    分别挖掘各语言的翻译，避免漏挖复合括号 gloss（如 "FAT (OBESE)"）。

    Returns:
        写入的映射总数
    """
    def _log(msg: str):
        if log:
            log.info(msg)

    # 使用 CRM 词形映射（word_form.lower() → [concept_ids]），与 word_extractor 保持一致
    # 旧版用 {gloss.lower(): concept_id}，会漏掉所有括号消歧 gloss（如 "fat (obese)"）
    from data_forge.kaikki.word_extractor import load_concept_map, load_concept_pos_map
    eng_concept_map = load_concept_map(session, "eng")   # {word_lower: [cid, ...]}
    concept_pos_map = load_concept_pos_map(session)       # {cid: "NOUN"|"VERB"|"ADJ"|...}

    # Kaikki pos → UPOS 映射，用于与 concept_pos_map 对齐做 POS 过滤
    _KAIKKI_TO_UPOS: dict[str, str] = {
        "noun": "NOUN", "verb": "VERB", "adj": "ADJ",
        "adv": "ADV", "num": "NUM", "name": "NOUN",
    }

    # ── 二级查找：Gloss 拆分映射 ──────────────────────────────────────────────
    # 覆盖 CRM 词形表无英文入口的三类概念：
    #   A) OR 多义融合："ANIMAL OR MEAT"  → "animal", "meat" 均触发此概念
    #   B) 复合数词：   "THIRTY TWO"     → "thirty-two", "thirty two" 触发
    #   C) 简单 gloss："WOODS"/"MANIOC" → gloss 本身即可作为 kaikki 词形备查
    _gloss_secondary: dict[str, list[str]] = {}
    for _cid, _gloss in session.execute(select(Concept.id, Concept.gloss)).all():
        if not _gloss:
            continue
        # 去掉括号消歧词："ALCOHOL (DRINK)" → "ALCOHOL"
        _clean = re.sub(r'\s*\(.*?\)', '', _gloss).strip()
        # OR 多义拆分："ANIMAL OR MEAT" → ["ANIMAL", "MEAT"]
        _parts = re.split(r'\bOR\b', _clean, flags=re.IGNORECASE) if 'OR' in _clean.upper() else [_clean]
        for _part in _parts:
            _base = _part.strip().lower()
            if not _base or len(_base) <= 1:
                continue
            # 同时索引空格版（"thirty two"）和连字符版（"thirty-two"）
            for _key in {_base, _base.replace(' ', '-')}:
                _gloss_secondary.setdefault(_key, []).append(_cid)

    total_mined = 0
    batches: dict = {}  # (concept_id, lang_id, word_form) → model_dump dict

    # 同时命中顶层 translations 或 senses 内部的 translations
    cursor = source_col.find(
        {"$or": [
            {"translations": {"$exists": True, "$ne": []}},
            {"senses.translations": {"$exists": True}},
        ]},
        no_cursor_timeout=True,
        batch_size=2000,
    )
    try:
        for doc in cursor:
            lemma = doc.get("word")
            if not lemma:
                continue

            # CRM 词形映射：一个英文词可对应多个概念（多义词）
            matched_ids = list(eng_concept_map.get(lemma.lower(), []))
            # 二级查找：gloss 拆分扩展（OR-多义 / 复合数词 / 简单 gloss 词）
            _lemma_key = lemma.lower()
            _gloss_ext = [
                cid for cid in _gloss_secondary.get(_lemma_key, [])
                if cid not in set(matched_ids)
            ]
            if _gloss_ext:
                matched_ids = matched_ids + _gloss_ext
            if not matched_ids:
                continue

            # 按 kaikki 词条的 POS 过滤，只保留 POS 匹配的概念
            # 防止 "fat"(adj) 的翻译被挖掘到 CICON_2095(fat 名词义)
            kaikki_pos = doc.get("pos", "")
            kaikki_upos = _KAIKKI_TO_UPOS.get(kaikki_pos, "")
            if kaikki_upos:
                filtered_ids = [
                    cid for cid in matched_ids
                    if concept_pos_map.get(cid, kaikki_upos) == kaikki_upos
                ]
                # 若 POS 过滤后为空（如 "unknown" pos 的词条），回退到全部概念
                if not filtered_ids:
                    filtered_ids = matched_ids
            else:
                # pos 为空或 "unknown"，对所有概念挖掘
                filtered_ids = matched_ids

            for trans in _iter_translations(doc):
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

                # 展开词形：处理斜杠分隔格式、去掉组合重音、中文简繁体展开
                forms = _expand_trans_word(word_form, normalized)

                for wf in forms:
                    if not wf:
                        continue
                    # 为每个 POS 匹配的概念各挖掘一条映射（多义词）
                    for matched_concept_id in filtered_ids:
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
