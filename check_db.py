"""
OpenLex v3.2 - 数据库验货探针 (Database Probe)
用于抽查 PG 漏斗的清洗质量，见证概念驱动词网的成型。
"""

from sqlalchemy import create_engine, select, func
from sqlalchemy.orm import Session
from openlex_core.models_pg import Word, WordSense, Concept, UnresolvedAlignment

# 连接你的 PostgreSQL 终极防线
engine = create_engine("postgresql+psycopg2://postgres:openlex_pg_password@localhost:5432/openlex_warehouse")

with Session(engine) as session:
    print("==========================================================")
    print("🏆 OpenLex v3.2 - 数据清洗成果抽查")
    print("==========================================================\n")

    # 1. 宏观统计
    word_count = session.query(Word).count()
    sense_count = session.query(WordSense).count()
    concept_count = session.query(Concept).count()
    dlq_count = session.query(UnresolvedAlignment).count()
    
    print(f"📊 【大盘统计】")
    print(f"   - 物理单词表 (Words) 总数: {word_count}")
    print(f"   - 词义桥梁表 (WordSenses) 总数: {sense_count}")
    print(f"   - 概念真理表 (Concepts) 总数: {concept_count}")
    print(f"   - 死信队列 (DLQ) 异常数: {dlq_count}\n")

    # 2. 微观连通性测试：随机抽取 10 个完美匹配的单词
    print("🔬 【完美挂载的词汇抽样 (Word -> Sense -> Concept)】")
    print(f"{'物理单词 (Lemma)':<20} | {'词性 (POS)':<10} | {'关联概念 (Gloss)':<20} | {'概念 ID'}")
    print("-" * 75)
    
    stmt = (
        select(Word.lemma, Word.pos, Concept.gloss, Concept.id)
        .join(WordSense, Word.id == WordSense.word_id)
        .join(Concept, WordSense.concept_id == Concept.id)
        .order_by(func.random()) # 随机抽样
        .limit(10)
    )
    
    results = session.execute(stmt).all()
    for r in results:
        print(f"{r.lemma:<20} | {r.pos:<10} | {r.gloss:<20} | {r.id}")
        
    print("\n==========================================================")