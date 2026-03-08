"""
OpenLex v3.2 - Mongo to PG Funnel (The Great Purge v2 - Full Extraction)
架构师防线：榨干 Kaikki JSON 的每一滴价值 (发音、释义、例句)，并维持极速的 PG 原生批量写入。
"""

from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
import hashlib
from openlex_core.models_pg import (
    Concept, Word, WordSense, ConceptDefinition, ExampleSentence, 
    SentenceWordLink, UnresolvedAlignment, ConcepticonRawMapping
)
from openlex_core.models_pydantic import (
    WordSchema, WordSenseSchema, ConceptDefinitionSchema, 
    ExampleSentenceSchema, SentenceWordLinkSchema, UnresolvedAlignmentSchema
)
from pydantic import ValidationError

def gen_id(*args) -> int:
    """
    🚀 架构师防线：使用 MD5 生成跨进程、跨机器绝对稳定的 i64 唯一主键。
    彻底抛弃带有随机盐的内置 hash()。
    """
    s = "_".join(map(str, args)).encode('utf-8')
    return int(hashlib.md5(s).hexdigest()[:15], 16) & ((1 << 63) - 1)

def flush_batches(session: Session, batches: dict):
    """动态并发冲刷：按正确的依赖顺序写入所有表"""
    write_order = [
        (Word, 'words', ['lang_id', 'lemma', 'pos']), 
        (WordSense, 'senses', ['word_id', 'concept_id']), 
        (ConceptDefinition, 'defs', ['id']),
        (ExampleSentence, 'sentences', ['id']),
        (SentenceWordLink, 'links', ['sentence_id', 'word_id', 'span_start']),
        (UnresolvedAlignment, 'dlq', ['concept_id', 'lang_id', 'failed_word_form'])
    ]
    
    for ModelClass, batch_key, index_elements in write_order:
        data_list = batches.get(batch_key, [])
        if data_list:
            stmt = pg_insert(ModelClass).values(data_list).on_conflict_do_nothing(index_elements=index_elements)
            session.execute(stmt)
            data_list.clear() 
    
    session.commit()

# ==========================================
# 🚀 架构师核心变更：多语言动态雷达
# ==========================================
def load_language_concept_map(session: Session, lang_id: str) -> dict:
    """
    加载当前冲刺语言的 Word Form -> Concept ID 映射。
    使用 asc() 排序，确保字典中后写入的高 Priority (如官方100) 覆盖低 Priority (如爬虫10)。
    """
    mappings = session.query(ConcepticonRawMapping).filter(
        ConcepticonRawMapping.lang_id == lang_id
    ).order_by(ConcepticonRawMapping.priority.asc()).all()
    
    lang_concept_map = {}
    for m in mappings:
        lang_concept_map[m.word_form.lower()] = m.concept_id
        
    return lang_concept_map


@asset(
    group_name="transformers",
    description="榨干 Kaikki JSON 的每一滴价值，提取发音、释义、例句入仓",
    deps=["kaikki_to_mongo", "seed_concepticon_to_pg", "seed_languages_to_pg", "mine_kaikki_translations_to_pg"]
)
def mongo_to_pg_words(context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    db = mongo.get_db()
    engine = pg.get_engine()
    stats = {}

    with Session(engine) as session:
        for lang_conf in active_langs:
            lang_id = lang_conf["lang_id"]
            
            # 🛡️ 架构师防线：装载当前语言专属的语义锚点雷达
            concept_map = load_language_concept_map(session, lang_id)
            if not concept_map:
                context.log.warning(f"⚠️ [{lang_id.upper()}] 的概念映射字典为空！如果本语言有数据，它们将全部流入死信队列。")
            
            source_col = db[f"kaikki_raw_{lang_id}"]
            total_docs = source_col.count_documents({})
            
            cursor = source_col.find(no_cursor_timeout=True, batch_size=5000)
            inserted_words = 0
            
            batches = {
                'words': [], 'senses': [], 'defs': [], 
                'sentences': [], 'links': [], 'dlq': []
            }
            
            try:
                for idx, doc in enumerate(cursor):
                    lemma = doc.get("word")
                    pos = doc.get("pos")
                    
                    if not lemma or not pos: continue
                    
                    # 🎯 架构师防线：使用专属雷达匹配
                    matched_concept_id = concept_map.get(lemma.lower())
                    if not matched_concept_id: 
                        continue # 漏斗无情过滤，非核心概念直接丢弃
                        
                    try:
                        # ---------------------------------------------------------
                        # 🧬 提取 1: Word (增加音标和音频)
                        # ---------------------------------------------------------
                        sounds = doc.get("sounds", [])
                        ipa = next((s.get("ipa") for s in sounds if "ipa" in s), None)
                        audio_url = next((s.get("audio") for s in sounds if "audio" in s), None)
                        
                        word_id = gen_id(lang_id, lemma, pos)
                        word_hash = doc.get("_openlex_etl_hash", "unknown")
                        
                        valid_word = WordSchema.model_validate({
                            "id": word_id, "lang_id": lang_id, "lemma": lemma, "pos": pos[:50],
                            "ipa": ipa[:255] if ipa else None,
                            "audio_url": audio_url[:1000] if audio_url else None,
                            "source_name": "Kaikki", "source_reference": word_hash
                        })
                        batches['words'].append(valid_word.model_dump())
                        
                        # ---------------------------------------------------------
                        # 🔗 提取 2: WordSense (关联概念)
                        # ---------------------------------------------------------
                        sense_id = gen_id("sense", word_id, matched_concept_id)
                        valid_sense = WordSenseSchema.model_validate({
                            "id": sense_id, "word_id": word_id, 
                            "concept_id": matched_concept_id, "is_primary": True
                        })
                        batches['senses'].append(valid_sense.model_dump())
                        
                        # ---------------------------------------------------------
                        # 📖 提取 3: 释义 (Definitions) & 例句 (Examples)
                        # ---------------------------------------------------------
                        senses_list = doc.get("senses", [])
                        for s in senses_list:
                            glosses = s.get("glosses", [])
                            for g in glosses:
                                if not g: continue
                                def_id = gen_id("def", sense_id, g[:50])
                                valid_def = ConceptDefinitionSchema.model_validate({
                                    "id": def_id, "word_sense_id": sense_id, "lang_id": lang_id,
                                    "definition_text": g, "source_reference": word_hash
                                })
                                batches['defs'].append(valid_def.model_dump())
                                
                            examples = s.get("examples", [])
                            for ex in examples:
                                text = ex.get("text")
                                translation = ex.get("english")
                                if not text: continue
                                
                                sentence_id = gen_id("sent", lang_id, text[:50])
                                valid_sent = ExampleSentenceSchema.model_validate({
                                    "id": sentence_id, "lang_id": lang_id, "text": text,
                                    "translation_text": translation, "source_reference": word_hash
                                })
                                batches['sentences'].append(valid_sent.model_dump())
                                
                                # 🎯 架构师防线：在例句中精确定位 lemma 的字符级锚点
                                # 先尝试精确匹配，再尝试大小写不敏感匹配，均失败则回落到首位
                                pos = text.find(lemma)
                                if pos == -1:
                                    pos = text.lower().find(lemma.lower())
                                if pos != -1:
                                    span_start = pos
                                    span_end = pos + len(lemma)
                                else:
                                    # 回落策略：lemma 可能在例句中以变形形式出现
                                    span_start = 0
                                    span_end = len(lemma)
                                
                                valid_link = SentenceWordLinkSchema.model_validate({
                                    "sentence_id": sentence_id, "word_id": word_id,
                                    "span_start": span_start, "span_end": span_end
                                })
                                batches['links'].append(valid_link.model_dump())

                        inserted_words += 1
                        
                    except ValidationError as e:
                        # 踢入死信队列
                        batches['dlq'].append(UnresolvedAlignmentSchema.model_validate({
                            "concept_id": matched_concept_id, "lang_id": lang_id,
                            "failed_word_form": lemma, "gloss": lemma, 
                            "source_reference": doc.get("_openlex_etl_hash", "unknown")
                        }).model_dump())
                        
                    # 并发冲刷
                    total_batch_size = sum(len(v) for v in batches.values())
                    if total_batch_size >= 5000:
                        flush_batches(session, batches)
                        context.log.info(f"⏳ [{lang_id.upper()}] 深度抽取中... 进度: {idx}/{total_docs} 词汇")
                        
                # 扫尾
                flush_batches(session, batches)
                    
            finally:
                cursor.close()
                
            context.log.info(f"🎉 {lang_id.upper()} 全量血肉提取完成！成功挂载 {inserted_words} 个富文本核心词汇。")
            stats[lang_id] = inserted_words

    return MaterializeResult(metadata={"enriched_stats": MetadataValue.json(stats)})