"""
OpenLex v3.2 - Mongo to PG Funnel (The Great Purge)
架构师防线：
1. 漏斗原则：仅保留能匹配 Concepticon 核心概念的词汇。
2. 极限性能：废弃 session.merge，启用 PostgreSQL 原生的 Bulk Insert ON CONFLICT DO NOTHING。
3. Pydantic 契约：所有入库数据必须通过 Schema 审判。
"""

from sqlalchemy.orm import Session
# 🚀 架构师防线：引入 PostgreSQL 原生的方言级插入语法
from sqlalchemy.dialects.postgresql import insert as pg_insert
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource

from openlex_core.models_pg import Concept, Word, WordSense, UnresolvedAlignment
from openlex_core.models_pydantic import WordSchema, WordSenseSchema, UnresolvedAlignmentSchema
from pydantic import ValidationError

def generate_word_id(lang_id: str, lemma: str, pos: str) -> int:
    return hash(f"{lang_id}_{lemma}_{pos}") & ((1 << 63) - 1)

def flush_batches(session: Session, words: list, senses: list, dlqs: list):
    """执行 PG 原生的高性能防冲突批量写入"""
    if words:
        stmt = pg_insert(Word).values(words).on_conflict_do_nothing(index_elements=['id'])
        session.execute(stmt)
    if senses:
        stmt = pg_insert(WordSense).values(senses).on_conflict_do_nothing(index_elements=['word_id', 'concept_id'])
        session.execute(stmt)
    if dlqs:
        stmt = pg_insert(UnresolvedAlignment).values(dlqs).on_conflict_do_nothing(index_elements=['concept_id', 'lang_id', 'failed_word_form'])
        session.execute(stmt)
    
    session.commit()
    words.clear()
    senses.clear()
    dlqs.clear()

@asset(
    group_name="transformers",
    description="从 MongoDB 湖泊抽取 Kaikki 数据，进行概念对齐与 Pydantic 清洗，合格者落入 PG 数仓",
    deps=["kaikki_to_mongo", "seed_concepticon_to_pg", "seed_languages_to_pg"]
)
def mongo_to_pg_words(context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    db = mongo.get_db()
    engine = pg.get_engine()
    stats = {}

    with Session(engine) as session:
        # 1. 构建概念锚点内存映射 (Gloss -> Concept ID)
        concepts = session.query(Concept).all()
        concept_map = {c.gloss.lower(): c.id for c in concepts}
        context.log.info(f"🧠 已加载 {len(concept_map)} 个 Concepticon 锚点到内存。")
        
        for lang_conf in active_langs:
            lang_id = lang_conf["lang_id"]
            source_col_name = f"kaikki_raw_{lang_id}"
            source_col = db[source_col_name]
            
            total_docs = source_col.count_documents({})
            context.log.info(f"🌊 正在清洗 {lang_id.upper()}，湖泊深度：{total_docs} 条记录...")
            
            cursor = source_col.find(no_cursor_timeout=True, batch_size=5000)
            
            inserted_words = 0
            dlq_count = 0
            skipped_count = 0
            
            # 分解为三个独立的字典批处理队列
            batch_words = []
            batch_senses = []
            batch_dlq = []
            
            try:
                for idx, doc in enumerate(cursor):
                    lemma = doc.get("word")
                    pos = doc.get("pos")
                    
                    if not lemma or not pos:
                        skipped_count += 1
                        continue
                        
                    lemma_lower = lemma.lower()
                    matched_concept_id = concept_map.get(lemma_lower)
                    
                    if not matched_concept_id:
                        skipped_count += 1
                        continue
                        
                    try:
                        word_id = generate_word_id(lang_id, lemma, pos)
                        
                        word_data = {
                            "id": word_id,
                            "lang_id": lang_id,
                            "lemma": lemma,
                            "pos": pos[:50], 
                            "source_name": "Kaikki",
                            "source_reference": doc.get("_openlex_etl_hash", "unknown")
                        }
                        valid_word = WordSchema.model_validate(word_data)
                        
                        sense_data = {
                            "word_id": word_id,
                            "concept_id": matched_concept_id,
                            "is_primary": True
                        }
                        valid_sense = WordSenseSchema.model_validate(sense_data)
                        
                        # 直接追加 Pydantic 生成的原生字典
                        batch_words.append(valid_word.model_dump())
                        batch_senses.append(valid_sense.model_dump())
                        inserted_words += 1
                        
                    except ValidationError as e:
                        dlq_data = {
                            "concept_id": matched_concept_id,
                            "lang_id": lang_id,
                            "failed_word_form": lemma,
                            "source_reference": doc.get("_openlex_etl_hash", "unknown"),
                            "gloss": lemma,
                            "best_score": 0.0
                        }
                        valid_dlq = UnresolvedAlignmentSchema.model_validate(dlq_data)
                        batch_dlq.append(valid_dlq.model_dump())
                        dlq_count += 1
                        
                    # 5. 极速写入防线 (每 2000 个源文档 Flush 一次)
                    if len(batch_words) >= 2000 or len(batch_dlq) >= 2000:
                        flush_batches(session, batch_words, batch_senses, batch_dlq)
                        context.log.info(f"⏳ [{lang_id.upper()}] 清洗进度: {idx}/{total_docs} (已挂载 {inserted_words} 个核心词，DLQ 积压: {dlq_count})")
                        
                # 扫尾
                flush_batches(session, batch_words, batch_senses, batch_dlq)
                    
            finally:
                cursor.close()
                
            context.log.info(f"🎉 {lang_id.upper()} 清洗完成！成功提取 {inserted_words} 个核心词，{dlq_count} 个异常进入 DLQ，{skipped_count} 个长尾词被隔离在湖中。")
            stats[lang_id] = {"inserted": inserted_words, "dlq": dlq_count, "skipped": skipped_count}

    return MaterializeResult(metadata={"purge_stats": MetadataValue.json(stats)})