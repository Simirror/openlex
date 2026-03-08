"""
OpenLex v3.2 - Kaikki Translations Miner
架构师防线：以 English 为桥梁，榨取 Wiktionary 的 translation 数组，辐射全球 50+ 语言图谱。
优先级设定：默认 Priority=10 (低于 Concepticon 官方的 100)。
"""

from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
from openlex_core.models_pg import Concept, ConcepticonRawMapping
from openlex_core.models_pydantic import ConcepticonRawMappingSchema
from pydantic import ValidationError

# ⚠️ 架构师预留插槽：你需要在这里引入真实的语言代码转换器
def mock_langcode_turner(wiktionary_code: str) -> str:
    """临时 Mock: 将 wiktionary 代码转为 ISO 639-3 (例如 zh -> zho, ja -> jpn)"""
    mapping = {"zh": "zho", "ja": "jpn", "de": "deu", "fr": "fra", "es": "spa", "en": "eng"}
    return mapping.get(wiktionary_code, wiktionary_code) 

@asset(
    group_name="transformers",
    description="解析英文 Kaikki 的 translations，生成多语言对齐映射表",
    deps=["kaikki_to_mongo", "seed_concepticon_to_pg"] # 依赖概念骨架和 Mongo 入湖
)
def mine_kaikki_translations_to_pg(context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource) -> MaterializeResult:
    # 仅提取当前配置冲刺的语言，防止全语种漫灌
    active_langs = {l["lang_id"] for l in load_active_sprint_languages()}
    
    db = mongo.get_db()
    source_col = db["kaikki_raw_eng"] # 🎯 强行指定读取英文集合
    engine = pg.get_engine()
    
    total_mined = 0
    batches = []

    with Session(engine) as session:
        # 1. 获取英文到 CICON_id 的基础锚点字典
        concepts = session.query(Concept).all()
        base_concept_map = {c.gloss.lower(): c.id for c in concepts}
        
        # 2. 从英文词典中只查带有 translations 字段的文档
        cursor = source_col.find({"translations": {"$exists": True, "$ne": []}}, no_cursor_timeout=True, batch_size=2000)
        
        try:
            for doc in cursor:
                lemma = doc.get("word")
                if not lemma: continue
                
                # 判断这个英文词是否属于核心概念
                matched_concept_id = base_concept_map.get(lemma.lower())
                if not matched_concept_id: continue
                
                # 遍历它的 translations
                translations = doc.get("translations", [])
                for trans in translations:
                    raw_lang_code = trans.get("code")
                    translated_word = trans.get("word")
                    
                    if not raw_lang_code or not translated_word: continue
                    
                    # 🛡️ 架构师防线：归一化语言代码
                    iso_lang_id = mock_langcode_turner(raw_lang_code)
                    
                    # 🛡️ 冲刺阀门：如果翻译的语言不在当前开发冲刺范围内，直接丢弃
                    if iso_lang_id not in active_langs: continue
                    
                    try:
                        valid_mapping = ConcepticonRawMappingSchema.model_validate({
                            "concept_id": matched_concept_id,
                            "lang_id": iso_lang_id,
                            "word_form": translated_word,
                            "priority": 10 # 赋予较低权重，让位于官方的 100
                        })
                        batches.append(valid_mapping.model_dump())
                        total_mined += 1
                        
                    except ValidationError:
                        continue # 字段破损直接丢弃
                        
                    # 并发冲刷 (Upsert)
                    if len(batches) >= 3000:
                        stmt = pg_insert(ConcepticonRawMapping).values(batches)
                        # 冲突处理：如果已经存在，更新 priority (取最大的那个)
                        stmt = stmt.on_conflict_do_update(
                            index_elements=['concept_id', 'lang_id', 'word_form'],
                            set_={'priority': stmt.excluded.priority}
                        )
                        session.execute(stmt)
                        session.commit()
                        batches.clear()
                        
            # 扫尾
            if batches:
                stmt = pg_insert(ConcepticonRawMapping).values(batches)
                stmt = stmt.on_conflict_do_update(
                    index_elements=['concept_id', 'lang_id', 'word_form'],
                    set_={'priority': stmt.excluded.priority}
                )
                session.execute(stmt)
                session.commit()
                
        finally:
            cursor.close()
            
        context.log.info(f"🎉 翻译提炼完成！共从英文 Wiktionary 成功挖掘 {total_mined} 条对齐映射。")

    return MaterializeResult(metadata={"total_translations_mined": total_mined})