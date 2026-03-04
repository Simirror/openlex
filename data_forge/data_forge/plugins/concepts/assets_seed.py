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
    
    seed_file_path = Path("data/seed_latest.jsonl") 
    
    if not seed_file_path.exists():
        raise FileNotFoundError(f"💥 找不到概念种子文件，请检查路径: {seed_file_path.absolute()}")

    concepts_table = table(
        "master_concepts",
        column("concept_id"), column("concept_type"), 
        column("gloss_en"), column("aliases"), column("metadata"), column("updated_at")
    )
    
    # 🚀 架构师防线：将 List 升级为 Dict，建立全局内存去重网
    pg_records_dict = {}
    meili_docs_dict = {}
    BATCH_SIZE = 2000

    # -----------------------------------------
    # 📦 1. 流式读取 JSONL 并内存去重组装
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
            
            # 🚀 如果存在重复 ID，这里直接覆盖，保留最后一次的记录，完美避开基数冲突
            pg_records_dict[concept_id] = {
                "concept_id": concept_id,
                "concept_type": "entity",
                "gloss_en": f"{anchor} ({meaning})" if meaning else anchor,
                "aliases": json.dumps([anchor] if anchor else []),
                "metadata": json.dumps({
                    "emoji": emoji,
                    "meaning_source": row.get("meaning_source", ""),
                    "curation_status": row.get("curation_status", "")
                })
            }
            
            meili_docs_dict[concept_id] = {
                "id": concept_id,
                "anchor": anchor,
                "meaning": meaning,
                "emoji": emoji
            }

    # 提取去重后的纯净数组
    pg_values = list(pg_records_dict.values())
    meili_values = list(meili_docs_dict.values())
    
    context.log.info(f"🛡️ 内存去重完毕！从文件中提取到 {len(pg_values)} 个唯一概念种子。")

    # -----------------------------------------
    # 🐘 2. 批量灌入 PostgreSQL (真理中心)
    # -----------------------------------------
    with pg_engine.begin() as conn:
        for i in range(0, len(pg_values), BATCH_SIZE):
            batch = pg_values[i:i + BATCH_SIZE]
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
    
    for i in range(0, len(meili_values), BATCH_SIZE):
        batch = meili_values[i:i + BATCH_SIZE]
        meili_index.add_documents(batch)
    
    meili_index.update_searchable_attributes([
        'meaning',
        'anchor'
    ])
    
    context.log.info(f"🎉 概念播种完毕！共计双写了 {len(pg_values)} 个 Q-Node。")
    return {"status": "success", "seeded_count": len(pg_values)}