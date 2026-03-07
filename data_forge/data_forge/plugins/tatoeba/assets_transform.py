import re
from typing import Dict
from dagster import asset, AssetExecutionContext
from pymongo import MongoClient
from sqlalchemy import text, table, column
from sqlalchemy.dialects.postgresql import insert

from data_forge.core_config import settings
from data_forge.db import get_pg_engine

@asset(
    group_name="data_warehouse",
    description="从 MongoDB 抽取例句，执行分词与 Span 计算，双写落库 PG (增量防线版)"
)
def tatoeba_pg_warehouse(context: AssetExecutionContext, tatoeba_mongodb_collection: str, pg_warehouse_schema: str) -> dict:
    mongo_client = MongoClient(settings.database.mongo_uri)
    db = mongo_client["openlex_lake"]
    pg_engine = get_pg_engine()
    
    stats = {"sentences_processed": 0, "sentences_inserted": 0, "links_inserted": 0, "sentences_skipped": 0}
    BATCH_SIZE = 1000

    sentences_table = table("example_sentences", column("id"), column("lang_id"), column("text"), column("source_name"), column("updated_at"))
    links_table = table("sentence_word_links", column("sentence_id"), column("word_id"), column("span_start"), column("span_end"))

    for lang_meta in settings.plugins.universal.tatoeba.target_languages:
        iso3 = lang_meta.iso_639_3
        
        # -----------------------------------------
        # 🧠 内存级大招 1：PG 词典哈希 (Hash Map)
        # -----------------------------------------
        word_cache: Dict[str, int] = {}
        with pg_engine.connect() as conn:
            result = conn.execute(text("SELECT id, lemma FROM words WHERE lang_id = :lang_id"), {"lang_id": iso3})
            for row in result:
                word_cache[row.lemma.lower()] = row.id
                
        context.log.info(f"🧠 已将 {len(word_cache)} 个 {iso3.upper()} 核心词汇加载至内存。")
        
        if not word_cache:
            context.log.warning(f"⚠️ {iso3.upper()} 词汇库为空！无法建立例句链接，跳过。")
            continue

        # -----------------------------------------
        # 🛡️ 内存级大招 2：建立已入仓例句的防线，阻断重复的正则计算！
        # -----------------------------------------
        existing_sentence_ids = set()
        with pg_engine.connect() as conn:
            # 仅抽取当前语言下的句子 ID
            result_s = conn.execute(text("SELECT id FROM example_sentences WHERE lang_id = :lang_id"), {"lang_id": iso3})
            for row in result_s:
                existing_sentence_ids.add(row.id)
                
        context.log.info(f"🛡️ 增量防线就绪！已缓存 {len(existing_sentence_ids)} 个已入仓的例句 ID。")

        collection = db[f"tatoeba_raw_{iso3}"]
        cursor = collection.find(no_cursor_timeout=True)
        
        batch_sentences = []
        batch_links = []
        
        try:
            for raw_doc in cursor:
                sentence_id = int(raw_doc["tatoeba_id"])
                
                # 🚀 致命拦截：如果句子已经算过 Span 并入仓了，直接放过！
                # 这一行代码能为你省下未来几个小时的 CPU 算力
                if sentence_id in existing_sentence_ids:
                    stats["sentences_skipped"] += 1
                    continue
                
                sentence_text = raw_doc.get("text", "")
                if not sentence_text:
                    continue
                    
                stats["sentences_processed"] += 1
                
                # -----------------------------------------
                # ⚔️ 核心算法：正则边界分词与 Span 捕获
                # -----------------------------------------
                has_valid_words = False
                for match in re.finditer(r"\b\w+(?:-\w+)*\b", sentence_text):
                    token = match.group(0).lower()
                    
                    if token in word_cache:
                        batch_links.append({
                            "sentence_id": sentence_id,
                            "word_id": word_cache[token],
                            "span_start": match.start(), 
                            "span_end": match.end()      
                        })
                        has_valid_words = True
                
                if has_valid_words:
                    batch_sentences.append({
                        "id": sentence_id,
                        "lang_id": iso3,
                        "text": sentence_text,
                        "source_name": "tatoeba"
                    })
                    
                # 批量落库双写逻辑
                if len(batch_sentences) >= BATCH_SIZE:
                    with pg_engine.begin() as conn:
                        stmt_s = insert(sentences_table).values(batch_sentences)
                        conn.execute(stmt_s.on_conflict_do_update(
                            index_elements=['id'],
                            set_={'text': stmt_s.excluded.text, 'updated_at': text("now()")}
                        ))
                        
                        if batch_links:
                            stmt_l = insert(links_table).values(batch_links)
                            conn.execute(stmt_l.on_conflict_do_nothing(
                                index_elements=['sentence_id', 'word_id', 'span_start']
                            ))
                            
                    stats["sentences_inserted"] += len(batch_sentences)
                    stats["links_inserted"] += len(batch_links)
                    batch_sentences, batch_links = [], []

            # 刷入尾部数据
            if batch_sentences:
                with pg_engine.begin() as conn:
                    stmt_s = insert(sentences_table).values(batch_sentences)
                    conn.execute(stmt_s.on_conflict_do_update(
                        index_elements=['id'], set_={'text': stmt_s.excluded.text, 'updated_at': text("now()")}
                    ))
                    if batch_links:
                        stmt_l = insert(links_table).values(batch_links)
                        conn.execute(stmt_l.on_conflict_do_nothing(index_elements=['sentence_id', 'word_id', 'span_start']))
                stats["sentences_inserted"] += len(batch_sentences)
                stats["links_inserted"] += len(batch_links)

        finally:
            cursor.close()

    context.log.info(f"🎉 Tatoeba 转换完成！正则处理: {stats['sentences_processed']} 条, 极速跳过: {stats['sentences_skipped']} 条, 入仓例句: {stats['sentences_inserted']}")
    return stats