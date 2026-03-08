"""
OpenLex v3.2 - Kaikki Translations Miner
架构师防线：以 English 为桥梁，榨取 Wiktionary 的 translation 数组，辐射全球 50+ 语言图谱。
优先级设定：默认 Priority=10 (低于 Concepticon 官方的 100)。
"""

from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue
import opencc # 🚀 引入繁简转换器
from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from openlex_core.models_pg import Concept, ConcepticonRawMapping
from openlex_core.models_pydantic import ConcepticonRawMappingSchema
from pydantic import ValidationError
from langcode_turner import langcode_turner  # ⚠️ 架构师预留插槽：引入真实的语言代码转换器

# 宏语言归一化：将 Kaikki 中可能出现的方言/细分代码映射回 languages.yaml 中激活的宏语言代码
# 例：Kaikki 英文词典的 translations 字段对中文用 'cmn'，但我们统一用 'zho'
_MACRO_LANG_MAP: dict[str, str] = {
    "cmn": "zho",  # 普通话 → 中文宏语言
    "yue": "zho",  # 粤语 → 中文宏语言
    "wuu": "zho",  # 吴语 → 中文宏语言
    "nan": "zho",  # 闽南语 → 中文宏语言
    "hak": "zho",  # 客家语 → 中文宏语言
    "nbr": "por",  # 巴西葡语 → 葡语
    "pes": "fas",  # 波斯语 → 波斯语宏语言
    "prs": "fas",  # 达里语 → 波斯语宏语言
    "zsm": "msa",  # 标准马来语 → 马来语
}


def _normalize_iso_to_active(iso_lang_id: str, active_langs: set[str]) -> str | None:
    """将 ISO 639-3 代码归一化为 active_langs 中的 lang_id，返回 None 表示不在激活集。"""
    if iso_lang_id in active_langs:
        return iso_lang_id
    macro = _MACRO_LANG_MAP.get(iso_lang_id)
    if macro and macro in active_langs:
        return macro
    return None


@asset(
    group_name="transformers",
    description="解析英文 Kaikki 的 translations，生成多语言对齐映射表",
    deps=["kaikki_to_mongo", "seed_concepticon_to_pg"]
)
def mine_kaikki_translations_to_pg(context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource) -> MaterializeResult:
    active_langs = {l["lang_id"] for l in load_active_sprint_languages()}
    db = mongo.get_db()
    source_col = db["kaikki_raw_eng"]
    engine = pg.get_engine()
    
    total_mined = 0
    # 🛡️ 架构师防线：将 batches 从 [] 改为 dict {} 进行内存级去重
    batches = {} 
# 🚀 架构师防线：初始化 OpenCC 转换器
    # t2s: 繁体转简体 / s2t: 简体转繁体
    t2s_converter = opencc.OpenCC('t2s')
    s2t_converter = opencc.OpenCC('s2t')
    with Session(engine) as session:
        concepts = session.query(Concept).all()
        base_concept_map = {c.gloss.lower(): c.id for c in concepts}
        
        cursor = source_col.find({"translations": {"$exists": True, "$ne": []}}, no_cursor_timeout=True, batch_size=2000)
        
        try:
            for doc in cursor:
                lemma = doc.get("word")
                if not lemma: continue
                
                matched_concept_id = base_concept_map.get(lemma.lower())
                if not matched_concept_id: continue
                
                translations = doc.get("translations", [])
                for trans in translations:
                    raw_lang_code = trans.get("code")
                    translated_word = trans.get("word")
                    
                    if not raw_lang_code or not translated_word: continue
                    try:
                        iso_lang_id = langcode_turner(raw_lang_code).iso_639_3
                    except Exception:
                        continue
                    # 宏语言归一化：将 cmn/yue 等归一化为 zho，再检查是否在激活集中
                    normalized_id = _normalize_iso_to_active(iso_lang_id, active_langs)
                    if normalized_id is None: continue
                    iso_lang_id = normalized_id
                    # 针对中文系 (zho)，进行简繁体双向展开
                    word_forms_to_insert = {translated_word} # 默认包含原始词
                    if iso_lang_id in ("zho",):
                        word_forms_to_insert.add(t2s_converter.convert(translated_word))
                        word_forms_to_insert.add(s2t_converter.convert(translated_word))                   
                    # 为每一个裂变出的词形生成映射
                    for wf in word_forms_to_insert:
                        if not wf: continue
                        
                        try:
                            valid_mapping = ConcepticonRawMappingSchema.model_validate({
                                "concept_id": matched_concept_id,
                                "lang_id": iso_lang_id,
                                "word_form": wf,
                                "priority": 10
                            })
                            
                            # 内存去重
                            dedup_key = (matched_concept_id, iso_lang_id, wf)
                            batches[dedup_key] = valid_mapping.model_dump()
                            
                        except ValidationError:
                            continue
                        
                    # 并发冲刷 (判断字典的 key 数量)
                    if len(batches) >= 3000:
                        # 转换回列表传递给 PG
                        data_to_insert = list(batches.values())
                        
                        stmt = pg_insert(ConcepticonRawMapping).values(data_to_insert)
                        stmt = stmt.on_conflict_do_update(
                            index_elements=['concept_id', 'lang_id', 'word_form'],
                            set_={'priority': stmt.excluded.priority}
                        )
                        session.execute(stmt)
                        session.commit()
                        
                        total_mined += len(batches)
                        context.log.info(f"⏳ 正在提炼翻译... 已挖掘 {total_mined} 条跨语言映射。")
                        batches.clear() # 清空字典
                        
            # 扫尾
            if batches:
                data_to_insert = list(batches.values())
                stmt = pg_insert(ConcepticonRawMapping).values(data_to_insert)
                stmt = stmt.on_conflict_do_update(
                    index_elements=['concept_id', 'lang_id', 'word_form'],
                    set_={'priority': stmt.excluded.priority}
                )
                session.execute(stmt)
                session.commit()
                total_mined += len(batches)
                
        finally:
            cursor.close()
            
        context.log.info(f"🎉 翻译提炼完成！共从英文 Wiktionary 成功挖掘 {total_mined} 条对齐映射。")

    return MaterializeResult(metadata={"total_translations_mined": total_mined})