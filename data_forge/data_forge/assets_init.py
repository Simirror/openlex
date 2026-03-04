from dagster import asset, AssetExecutionContext
from sqlalchemy import text
from data_forge.db import get_pg_engine


@asset(
    group_name="infrastructure", description="0. 探测并初始化 PostgreSQL 物理数仓结构"
)
def pg_warehouse_schema(context: AssetExecutionContext) -> str:
    engine = get_pg_engine()

    # 🚀 极其严谨的 DDL 幂等建表语句
    ddl_script = """
    -- 1. 词汇主表
    CREATE TABLE IF NOT EXISTS words (
        id BIGINT PRIMARY KEY,
        lang_id VARCHAR(10) NOT NULL,
        lemma VARCHAR(255) NOT NULL,
        pos VARCHAR(50) NOT NULL,
        ipa VARCHAR(255),
        traits JSONB,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );

    -- 2. 例句主表
    CREATE TABLE IF NOT EXISTS example_sentences (
        id BIGINT PRIMARY KEY,
        lang_id VARCHAR(10) NOT NULL,
        text TEXT NOT NULL,
        source_name VARCHAR(50),
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );

    -- 3. 跨表映射桥梁表 (Span 对齐)
    CREATE TABLE IF NOT EXISTS sentence_word_links (
        sentence_id BIGINT NOT NULL,
        word_id BIGINT NOT NULL,
        span_start INT NOT NULL,
        span_end INT NOT NULL,
        PRIMARY KEY (sentence_id, word_id, span_start),
        FOREIGN KEY (sentence_id) REFERENCES example_sentences(id) ON DELETE CASCADE,
        FOREIGN KEY (word_id) REFERENCES words(id) ON DELETE CASCADE
    );
    -- 4. 终极真理：跨语言概念主表 (Q-Nodes)
    CREATE TABLE IF NOT EXISTS master_concepts (
        concept_id VARCHAR(50) PRIMARY KEY,  -- 例如 'Q108'
        concept_type VARCHAR(50) DEFAULT 'entity',
        gloss_en TEXT NOT NULL,              -- 核心英文锚点释义
        aliases JSONB,                       -- 多语言别名/同义词映射
        metadata JSONB,                      -- 存储维基百科链接、图片等扩展属性
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );

    -- 5. 黄金桥梁：符号(Word)与灵魂(Concept)的对齐表
    CREATE TABLE IF NOT EXISTS concept_word_links (
        concept_id VARCHAR(50) NOT NULL,
        word_id BIGINT NOT NULL,
        confidence_score FLOAT DEFAULT 1.0,  -- 对齐置信度 (机器匹配可能<1.0，人工确认为1.0)
        aligned_by VARCHAR(50) NOT NULL,     -- 记录是谁对齐的 (如 'meilisearch_bot', 'human')
        PRIMARY KEY (concept_id, word_id),
        FOREIGN KEY (concept_id) REFERENCES master_concepts(concept_id) ON DELETE CASCADE,
        FOREIGN KEY (word_id) REFERENCES words(id) ON DELETE CASCADE
    );
    """

    try:
        # 使用 engine.begin() 开启事务，保证三张表要么全建成功，要么全失败回滚
        with engine.begin() as conn:
            conn.execute(text(ddl_script))
        context.log.info("🐘 PostgreSQL 数仓环境检测完毕，物理表基建就绪！")
        return "SCHEMA_READY"
    except Exception as e:
        context.log.error(f"💥 数仓基建初始化失败，请检查数据库连接或权限: {e}")
        raise
