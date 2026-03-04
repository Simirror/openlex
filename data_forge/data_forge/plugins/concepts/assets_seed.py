import json
from pathlib import Path
from dagster import asset, AssetExecutionContext
from sqlalchemy import text, table, column
from sqlalchemy.dialects.postgresql import insert

from data_forge.db import get_pg_engine
from data_forge.meili import get_meili_client

@asset(
    group_name="knowledge_graph",
    description="从 seed_builder 产出的 JSONL 文件中读取概念并双写到 PG 与 Meilisearch"
)
def master_concepts_seed(context: AssetExecutionContext, pg_warehouse_schema: str) -> dict:
    pg_engine = get_pg_engine()
    meili = get_meili_client()
    
    # 🚀 请确保这里的路径指向你真实生成的 seed_builder 文件！
    # 如果文件在其他地方，请修改此处的路径。
    seed_file_path = Path("data/seed_latest.jsonl") 
    
    if not seed_file_path.exists():
        raise FileNotFoundError(f"💥 找不到概念种子文件，请检查路径: {seed_file_path.absolute()}")

    # 声明 PG 表映射
    concepts_table = table(
        "master_concepts",
        column("concept_id"), column("concept_type"), 
        column("gloss_en"), column("aliases"), column("metadata"), column("updated_at")
    )
    
    pg_records = []
    meili_docs = []
    BATCH_SIZE = 2000
    total_processed = 0

    # -----------------------------------------
    # 📦 1. 流式读取 JSONL 并组装数据
    # -----------------------------------------
    with open(seed_file_path, 'r', encoding='utf-8') as f:
        for line in f:
            if not line.strip():
                continue
            
            row = json.loads(line)
            concept_id = row["id"]
            anchor = row.get("english_anchor", "")
            meaning = row.get("universal_meaning", "")
            emoji = row.get("emoji", "")
            
            # 🐘 PG 数据组装
            pg_records.append({
                "concept_id": concept_id,
                "concept_type": "entity",
                # 将锚点和释义组合成标准的解释
                "gloss_en": f"{anchor} ({meaning})",
                # 将英文锚点存入别名数组
                "aliases": json.dumps([anchor]),
                # 杂项放入 JSONB，保留极致的扩展性
                "metadata": json.dumps({
                    "emoji": emoji,
                    "meaning_source": row.get("meaning_source", ""),
                    "curation_status": row.get("curation_status", "")
                })
            })
            
            # 🔍 Meili 数据组装 (为了极致的搜索体验，我们将字段打平)
            meili_docs.append({
                "id": concept_id,
                "anchor": anchor,
                "meaning": meaning,
                "emoji": emoji
            })
            total_processed += 1

    # -----------------------------------------
    # 🐘 2. 批量灌入 PostgreSQL (真理中心)
    # -----------------------------------------
    context.log.info(f"🐘 开始将 {total_processed} 个概念种子写入 PostgreSQL...")
    with pg_engine.begin() as conn:
        # 分批插入防止 SQL 过大
        for i in range(0, len(pg_records), BATCH_SIZE):
            batch = pg_records[i:i + BATCH_SIZE]
            stmt = insert(concepts_table).values(batch)
            conn.execute(stmt.on_conflict_do_update(
                index_elements=['concept_id'],
                set_={
                    'gloss_en': stmt.excluded.gloss_en,
                    'aliases': stmt.excluded.aliases,
                    'metadata': stmt.excluded.metadata,
                    'updated_at': text("now()")
                }
            ))

    # -----------------------------------------
    # 🔍 3. 批量推入 Meilisearch (搜索罗盘)
    # -----------------------------------------
    index_name = "concepts"
    context.log.info(f"🔍 正在连接 Meilisearch 索引 [{index_name}]...")
    meili_index = meili.index(index_name)
    
    # 将文档分批推入 Meili
    for i in range(0, len(meili_docs), BATCH_SIZE):
        batch = meili_docs[i:i + BATCH_SIZE]
        meili_index.add_documents(batch)
    
    # 🚀 架构师防线：配置检索引擎权重
    # 当外语单词拿着释义来搜索时，优先匹配 'meaning'，其次是 'anchor'
    meili_index.update_searchable_attributes([
        'meaning',
        'anchor'
    ])
    
    context.log.info(f"🎉 概念播种完毕！共计双写了 {total_processed} 个 Q-Node。")
    return {"status": "success", "seeded_count": total_processed}