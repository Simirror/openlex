from dagster import asset, AssetExecutionContext
from sqlalchemy import text
from data_forge.db import get_pg_engine


@asset(
    group_name="infrastructure", description="0. 探测并初始化 PostgreSQL 物理数仓结构"
)
def pg_warehouse_schema(context: AssetExecutionContext) -> str:
    engine = get_pg_engine()

    # DDL 完全幂等，无论执行多少次都安全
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

    -- 3. 例句-词汇 Span 对齐桥梁表
    CREATE TABLE IF NOT EXISTS sentence_word_links (
        sentence_id BIGINT NOT NULL,
        word_id BIGINT NOT NULL,
        span_start INT NOT NULL,
        span_end INT NOT NULL,
        PRIMARY KEY (sentence_id, word_id, span_start),
        FOREIGN KEY (sentence_id) REFERENCES example_sentences(id) ON DELETE CASCADE,
        FOREIGN KEY (word_id) REFERENCES words(id) ON DELETE CASCADE
    );

    -- 4. 跨语言概念主表 (Concepticon 驱动，主键格式: CICON_{ID})
    CREATE TABLE IF NOT EXISTS master_concepts (
        concept_id   VARCHAR(30) PRIMARY KEY,        -- 如 'CICON_27'
        concepticon_id INTEGER UNIQUE NOT NULL,       -- Concepticon 原始数字 ID
        gloss        VARCHAR(255) NOT NULL,           -- 英文概念名 (GLOSS 列)
        semantic_field VARCHAR(100),                  -- 语义域 (SEMANTICFIELD 列)
        ontological_category VARCHAR(30),            -- 本体类型
        universal_pos VARCHAR(20) NOT NULL,           -- 由 ontological_category 映射
        definition   TEXT,                            -- DEFINITION 列
        curation_status VARCHAR(20) DEFAULT 'draft',
        updated_at   TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP
    );

    -- 5. Concepticon 语言映射暂存表 (Phase B 写入，Phase C 消费)
    --    无 FK 约束，作为轻量级缓存，允许在 words 表就绪前写入
    CREATE TABLE IF NOT EXISTS concepticon_raw_mappings (
        id         BIGSERIAL PRIMARY KEY,
        concept_id VARCHAR(30) NOT NULL,
        lang_id    VARCHAR(10) NOT NULL,
        word_form  VARCHAR(255) NOT NULL,
        priority   INTEGER NOT NULL DEFAULT 1,
        UNIQUE (concept_id, lang_id, word_form)
    );

    -- 6. 概念-词汇对齐桥梁表
    CREATE TABLE IF NOT EXISTS concept_word_links (
        concept_id       VARCHAR(30) NOT NULL,
        word_id          BIGINT NOT NULL,
        confidence_score FLOAT DEFAULT 1.0,
        aligned_by       VARCHAR(50) NOT NULL,
        PRIMARY KEY (concept_id, word_id),
        FOREIGN KEY (concept_id) REFERENCES master_concepts(concept_id) ON DELETE CASCADE,
        FOREIGN KEY (word_id) REFERENCES words(id) ON DELETE CASCADE
    );

    -- 7. 死信队列：对齐失败的概念 (DLQ)
    CREATE TABLE IF NOT EXISTS unresolved_alignments (
        id         BIGSERIAL PRIMARY KEY,
        concept_id VARCHAR(30) NOT NULL,
        lang_id    VARCHAR(10) NOT NULL,
        gloss      VARCHAR(255) NOT NULL,
        best_score FLOAT,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        UNIQUE (concept_id, lang_id)
    );

    -- ----------------------------------------------------------------
    -- 迁移补丁：为已存在的旧表补齐新列 (幂等，ADD COLUMN IF NOT EXISTS)
    -- ----------------------------------------------------------------
    ALTER TABLE master_concepts ADD COLUMN IF NOT EXISTS concepticon_id      INTEGER;
    ALTER TABLE master_concepts ADD COLUMN IF NOT EXISTS gloss                VARCHAR(255);
    ALTER TABLE master_concepts ADD COLUMN IF NOT EXISTS semantic_field       VARCHAR(100);
    ALTER TABLE master_concepts ADD COLUMN IF NOT EXISTS ontological_category VARCHAR(30);
    ALTER TABLE master_concepts ADD COLUMN IF NOT EXISTS universal_pos        VARCHAR(20);
    ALTER TABLE master_concepts ADD COLUMN IF NOT EXISTS definition           TEXT;
    ALTER TABLE master_concepts ADD COLUMN IF NOT EXISTS curation_status      VARCHAR(20) DEFAULT 'draft';
    ALTER TABLE master_concepts ADD COLUMN IF NOT EXISTS updated_at           TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP;

    -- 旧列 gloss_en 可能带 NOT NULL 约束，先去掉以防 INSERT 冲突
    DO $$
    BEGIN
        IF EXISTS (
            SELECT 1 FROM information_schema.columns
            WHERE table_name = 'master_concepts' AND column_name = 'gloss_en'
        ) THEN
            ALTER TABLE master_concepts ALTER COLUMN gloss_en DROP NOT NULL;
        END IF;
    END$$;

    -- concepticon_id 唯一约束（只在约束不存在时添加，用 DO BLOCK 保护）
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conname = 'master_concepts_concepticon_id_key'
        ) THEN
            ALTER TABLE master_concepts ADD CONSTRAINT master_concepts_concepticon_id_key UNIQUE (concepticon_id);
        END IF;
    END$$;

    -- concepticon_raw_mappings: 补全 UNIQUE 约束（旧表可能缺失）
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conname = 'concepticon_raw_mappings_concept_id_lang_id_word_form_key'
        ) THEN
            ALTER TABLE concepticon_raw_mappings
                ADD CONSTRAINT concepticon_raw_mappings_concept_id_lang_id_word_form_key
                UNIQUE (concept_id, lang_id, word_form);
        END IF;
    END$$;

    -- concept_word_links: 补全 PRIMARY KEY 约束（旧表可能缺失）
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conname = 'concept_word_links_pkey'
        ) THEN
            ALTER TABLE concept_word_links
                ADD CONSTRAINT concept_word_links_pkey
                PRIMARY KEY (concept_id, word_id);
        END IF;
    END$$;

    -- unresolved_alignments: 补全 UNIQUE 约束（旧表可能缺失）
    DO $$
    BEGIN
        IF NOT EXISTS (
            SELECT 1 FROM pg_constraint
            WHERE conname = 'unresolved_alignments_concept_id_lang_id_key'
        ) THEN
            ALTER TABLE unresolved_alignments
                ADD CONSTRAINT unresolved_alignments_concept_id_lang_id_key
                UNIQUE (concept_id, lang_id);
        END IF;
    END$$;

    -- 8. 审计快照表：记录每次流水线运行后的词典完整度指标
    CREATE TABLE IF NOT EXISTS lexicon_audit_snapshots (
        id                    BIGSERIAL PRIMARY KEY,
        snapshot_at           TIMESTAMP WITH TIME ZONE DEFAULT CURRENT_TIMESTAMP,
        lang_id               VARCHAR(10) NOT NULL,
        total_concepts        INTEGER NOT NULL,
        aligned_concepts      INTEGER NOT NULL,
        exact_aligned         INTEGER NOT NULL,
        meili_aligned         INTEGER NOT NULL,
        dlq_count             INTEGER NOT NULL,
        coverage_pct          FLOAT NOT NULL,
        word_count            INTEGER NOT NULL,
        ipa_coverage_pct      FLOAT NOT NULL,
        sentence_coverage_pct FLOAT NOT NULL
    );
    """

    try:
        with engine.begin() as conn:
            conn.execute(text(ddl_script))
        context.log.info("🐘 PostgreSQL 数仓环境检测完毕，8 张物理表基建就绪！")
        return "SCHEMA_READY"
    except Exception as e:
        context.log.error(f"💥 数仓基建初始化失败，请检查数据库连接或权限: {e}")
        raise
