"""
OpenLex v3.2 - Concepticon Backbone Seeder
架构师防线：
1. 直接入仓：绝对真理数据跳过数据湖，直接锚定 PostgreSQL。
2. 语义降维：将 Ontological Category 转化为 Universal POS。
3. 严格契约：使用 Pydantic 的 ConceptSchema 进行入库前安检。
"""

import csv
from pathlib import Path
from sqlalchemy.orm import Session
from dagster import asset, AssetExecutionContext, MaterializeResult

from data_forge.resources.pg_resource import PostgresResource
from openlex_core.models_pg import Concept
from openlex_core.models_pydantic import ConceptSchema
from pydantic import ValidationError

# 定位 Git Submodule 中的真理文件
PROJECT_ROOT = Path(__file__).resolve().parents[4]
CONCEPTICON_TSV_PATH = PROJECT_ROOT / "concepticon-data" / "concepticondata" / "concepticon.tsv"

def map_ontological_to_pos(onto_category: str) -> str:
    """将本体分类降维映射为 Universal POS"""
    if not onto_category:
        return "X"
    cat = onto_category.upper()
    if "PERSON" in cat or "THING" in cat:
        return "NOUN"
    if "ACTION" in cat or "PROCESS" in cat:
        return "VERB"
    if "PROPERTY" in cat:
        return "ADJ"
    return "X"

@asset(
    group_name="seeders",
    description="解析 Git Submodule 中的 concepticon.tsv，将其作为绝对真理铸入 PostgreSQL 漏斗"
)
def seed_concepticon_to_pg(context: AssetExecutionContext, pg: PostgresResource) -> MaterializeResult:
    if not CONCEPTICON_TSV_PATH.exists():
        raise FileNotFoundError(f"找不到 Concepticon 数据: {CONCEPTICON_TSV_PATH}。请确认已执行 git submodule update --init")
        
    engine = pg.get_engine()
    inserted_count = 0
    skipped_count = 0
    
    with Session(engine) as session:
        # 1. 读取 TSV 文件
        with open(CONCEPTICON_TSV_PATH, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f, delimiter='\t')
            
            for row in reader:
                raw_id = row.get("ID")
                if not raw_id:
                    continue
                    
                # 2. 组装数据并推入 Pydantic 防线接受审判
                try:
                    concept_data = {
                        "id": f"CICON_{raw_id}",
                        "concepticon_id": int(raw_id),
                        "gloss": row.get("GLOSS", ""),
                        "semantic_field": row.get("SEMANTICFIELD", ""),
                        "ontological_category": row.get("ONTOLOGICAL_CATEGORY", ""),
                        "universal_pos": map_ontological_to_pos(row.get("ONTOLOGICAL_CATEGORY", "")),
                        "definition": row.get("DEFINITION", "")
                    }
                    
                    # Pydantic 严格校验 (如：确保 ID 必须是 CICON_xxx 格式)
                    validated_concept = ConceptSchema.model_validate(concept_data)
                    
                except ValidationError as e:
                    context.log.warning(f"⚠️ 概念 {raw_id} 未通过校验，已跳过: {e}")
                    skipped_count += 1
                    continue
                
                # 3. 幂等写入 PostgreSQL (若已存在则跳过，保持敏捷)
                existing = session.query(Concept).filter_by(id=validated_concept.id).first()
                if not existing:
                    # 利用 Pydantic 模型直接生成 SQLAlchemy 模型
                    new_concept = Concept(**validated_concept.model_dump())
                    session.add(new_concept)
                    inserted_count += 1
                    
            session.commit()
            
    context.log.info(f"🎉 概念真理网铸造完毕！新增 {inserted_count} 个概念，跳过 {skipped_count} 个异常/重复项。")
    
    return MaterializeResult(
        metadata={
            "inserted_concepts": inserted_count,
            "skipped_concepts": skipped_count
        }
    )