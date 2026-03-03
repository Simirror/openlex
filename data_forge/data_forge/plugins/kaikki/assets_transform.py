import mmh3  # 使用 MurmurHash3 生成 64位 int 主键 (需在 pyproject.toml 补充 mmh3)
from typing import List, Dict, Any
from dagster import asset, AssetExecutionContext
from pymongo import MongoClient

# 1. 顶部导入：移除单一的 text，引入 table 和 column
from sqlalchemy import text, table, column
from sqlalchemy.dialects.postgresql import insert

# 导入我们上一步写的 Pydantic 契约
from .models_pydantic import KaikkiWordRecord
from data_forge.core_config import settings
from data_forge.db import get_pg_engine

# 假设的内部库，获取 SQLAlchemy 引擎
# from openlex_core.src.db_session import get_pg_engine


def generate_word_id(lang_id: str, lemma: str, pos: str) -> int:
    """
    根据 DBML 设计：word.id 是 SipHash/MurmurHash 产生的 int64
    确保同语言、同拼写、同词性的词，无论跑多少次流水线，ID 绝对一致。
    """
    key = f"{lang_id}::{lemma}::{pos}".encode("utf-8")
    # 生成有符号的 64 位整数以适配 PostgreSQL 的 bigint
    return mmh3.hash64(key, signed=True)[0]


@asset(
    group_name="data_warehouse",
    description="从 MongoDB 抽取清洗 Kaikki 数据，并批量灌入 PostgreSQL",
)
def kaikki_pg_warehouse(
    context: AssetExecutionContext, kaikki_mongodb_collection: str
) -> dict:
    mongo_client = MongoClient(settings.database.mongo_uri)
    db = mongo_client["openlex_lake"]
    pg_engine = get_pg_engine()

    stats = {"processed": 0, "inserted": 0, "dlq_dropped": 0}
    BATCH_SIZE = 2000

    # 🚀 架构师核心修复：声明一个轻量级的词汇表结构，仅包含 Upsert 需要感知的列
    words_table = table(
        "words", column("id"), column("ipa"), column("traits"), column("updated_at")
    )

    for lang in settings.plugins.get("kaikki").target_languages:
        collection_name = f"kaikki_raw_{lang.lower()}"
        collection = db[collection_name]

        # 使用 yield 流式读取 MongoDB，防 OOM
        cursor = collection.find(no_cursor_timeout=True)

        batch_words = []

        try:
            for raw_doc in cursor:
                stats["processed"] += 1

                # -----------------------------------------
                # ⚔️ 关卡 1: Pydantic 严格内存清洗
                # -----------------------------------------
                try:
                    # 将松散的 dict 压入强类型的模型
                    clean_word = KaikkiWordRecord(**raw_doc)
                except Exception as e:
                    # 脏数据拦截！不阻断主流程，记录入 DLQ
                    stats["dlq_dropped"] += 1
                    # 真实生产中这里应将 raw_doc 写入特定的 dlq_records 表或集合
                    continue

                # -----------------------------------------
                # ⚔️ 关卡 2: 映射到 DBML 物理表结构
                # -----------------------------------------
                word_id = generate_word_id(lang, clean_word.word, clean_word.pos)
                best_ipa = clean_word.get_best_ipa()

                batch_words.append(
                    {
                        "id": word_id,
                        "lang_id": lang,
                        "lemma": clean_word.word,
                        "pos": clean_word.pos,  # 已在 Pydantic 层被映射为标准 pos
                        "ipa": best_ipa,
                        "source_name": "kaikki",
                        # JSON 类型字段需转储
                        "traits": {"senses_count": len(clean_word.senses)},
                    }
                )

                # -----------------------------------------
                # ⚔️ 关卡 3: 批量落盘 PostgreSQL
                # -----------------------------------------
                if len(batch_words) >= BATCH_SIZE:
                    with pg_engine.begin() as conn:
                        # 🚀 修复：将 text("words") 替换为 words_table
                        stmt = insert(words_table).values(batch_words)
                        upsert_stmt = stmt.on_conflict_do_update(
                            index_elements=["id"],
                            set_={
                                "ipa": stmt.excluded.ipa,
                                "traits": stmt.excluded.traits,
                                "updated_at": text("now()"),
                            },
                        )
                        conn.execute(upsert_stmt)

                    stats["inserted"] += len(batch_words)
                    context.log.info(
                        f"[{lang}] 成功清洗并 Upsert {stats['inserted']} 条核心词汇..."
                    )
                    batch_words = []

            # 刷入尾部数据 (同样修复这里！)
            if batch_words:
                with pg_engine.begin() as conn:
                    # 🚀 修复：将 text("words") 替换为 words_table
                    stmt = insert(words_table).values(batch_words)
                    upsert_stmt = stmt.on_conflict_do_update(
                        index_elements=["id"],
                        set_={
                            "ipa": stmt.excluded.ipa,
                            "traits": stmt.excluded.traits,
                            "updated_at": text("now()"),
                        },
                    )
                    conn.execute(upsert_stmt)
                stats["inserted"] += len(batch_words)
        finally:
            cursor.close()  # 极度重要：释放 MongoDB 游标，防止服务端游标泄漏

    context.log.info(
        f"🎉 转换完成！总读取: {stats['processed']}, 成功入仓: {stats['inserted']}, 踢入 DLQ: {stats['dlq_dropped']}"
    )
    return stats
