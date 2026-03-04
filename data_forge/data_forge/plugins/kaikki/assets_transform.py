import json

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
    context: AssetExecutionContext,
    kaikki_mongodb_collection: str,
    pg_warehouse_schema: str,
) -> dict:
    mongo_client = MongoClient(settings.database.mongo_uri)
    db = mongo_client["openlex_lake"]
    pg_engine = get_pg_engine()

    stats = {"processed": 0, "inserted": 0, "dlq_dropped": 0}
    BATCH_SIZE = 2000

    words_table = table(
        "words",
        column("id"),
        column("lang_id"),  # 补齐
        column("lemma"),  # 补齐
        column("pos"),  # 补齐
        column("ipa"),
        column("traits"),
        column("updated_at"),
    )

    for lang_meta in settings.plugins.get("kaikki").target_languages:
        iso3 = lang_meta.iso_639_3  # 提取纯正的 iso-639-3 代码 (如 'est')
        # 🚀 修复：使用 iso3 拼接集合名称
        collection_name = f"kaikki_raw_{iso3}"
        collection = db[collection_name]
        cursor = collection.find(no_cursor_timeout=True)

        # 🚀 修复 1：将 list 升级为 dict，彻底阻断批次内 ID 重复
        batch_words_dict = {}

        try:
            for raw_doc in cursor:
                stats["processed"] += 1
                try:
                    record = KaikkiWordRecord(**raw_doc)
                    word_id = generate_word_id(iso3, record.word, record.pos)

                    new_senses = [s.model_dump() for s in record.senses]
                    new_ipa = record.get_best_ipa()

                    if word_id in batch_words_dict:
                        # 💥 🚀 修复 2：发生批次内碰撞！完美合并 Senses 数据，不丢失任何词源
                        existing_traits = json.loads(
                            batch_words_dict[word_id]["traits"]
                        )
                        existing_traits["senses"].extend(new_senses)
                        batch_words_dict[word_id]["traits"] = json.dumps(
                            existing_traits
                        )

                        # 如果之前没发音，现在有了，就补上
                        if not batch_words_dict[word_id]["ipa"] and new_ipa:
                            batch_words_dict[word_id]["ipa"] = new_ipa
                    else:
                        # 全新词汇，正常记录
                        batch_words_dict[word_id] = {
                            "id": word_id,
                            "lang_id": iso3,
                            "lemma": record.word,
                            "pos": record.pos,
                            "ipa": new_ipa,
                            "traits": json.dumps({"senses": new_senses}),
                        }
                except Exception as e:
                    stats["dlq_dropped"] += 1
                    continue

                # -----------------------------------------
                # ⚔️ 关卡 3: 批量落盘 PostgreSQL
                # -----------------------------------------
                if len(batch_words_dict) >= BATCH_SIZE:
                    with pg_engine.begin() as conn:
                        # 🚀 修复 3：提取 dict 的 values 转为 list 发给 SQL
                        stmt = insert(words_table).values(
                            list(batch_words_dict.values())
                        )
                        upsert_stmt = stmt.on_conflict_do_update(
                            index_elements=["id"],
                            set_={
                                "ipa": stmt.excluded.ipa,
                                "traits": stmt.excluded.traits,
                                "updated_at": text("now()"),
                            },
                        )
                        conn.execute(upsert_stmt)

                    stats["inserted"] += len(batch_words_dict)
                    context.log.info(
                        f"[{iso3.upper()}] 成功合并清洗并 Upsert {stats['inserted']} 条核心词汇..."
                    )
                    batch_words_dict.clear()  # 🚀 清空字典，迎接下一个批次

            # 刷入尾部数据
            if batch_words_dict:
                with pg_engine.begin() as conn:
                    stmt = insert(words_table).values(list(batch_words_dict.values()))
                    upsert_stmt = stmt.on_conflict_do_update(
                        index_elements=["id"],
                        set_={
                            "ipa": stmt.excluded.ipa,
                            "traits": stmt.excluded.traits,
                            "updated_at": text("now()"),
                        },
                    )
                    conn.execute(upsert_stmt)
                stats["inserted"] += len(batch_words_dict)
        finally:
            cursor.close()  # 极度重要：释放 MongoDB 游标，防止服务端游标泄漏

    context.log.info(
        f"🎉 转换完成！总读取: {stats['processed']}, 成功入仓: {stats['inserted']}, 踢入 DLQ: {stats['dlq_dropped']}"
    )
    return stats
