"""
data-forge/src/data_forge/transformers/tatoeba_to_pg.py
============================================================
Tatoeba MongoDB → PG 转换器（Dagster @asset）

负责：
  1. 读取 MongoDB `tatoeba_raw_{lang_id}` 中的原始例句
  2. 基于 PG `words` 表构建词形索引，进行字符级 Span 对齐
  3. 写入 PG `example_sentences` + `sentence_word_links`

Span 对齐策略：
  - 空格分隔语言（word_boundaries='space'）：分词后对每个 Token 做精确词边界匹配
  - 表意文字（word_boundaries='none'）：最长优先子串匹配（Aho-Corasick 退化版）

断点续传：
  - 依赖 PG 的 ON CONFLICT DO NOTHING（example_sentences.id + sentence_word_links PK）
  - Tatoeba sentence_id 直接用作 example_sentences.id（整数稳定）

外键安全：
  - 仅处理 `words` 表中已有的 lang_id（保证 example_sentences 的 FK 约束）
  - 仅写入能找到至少一个 Span 的例句（无 Span 例句对引擎无意义）

依赖资产：
  - `tatoeba_extract`（MongoDB 中需有 tatoeba_raw_* 数据）
  - `mongo_to_pg_words`（PG words 表需已就绪）
"""

import re
import logging
from collections import defaultdict
from typing import Any, Iterator

from dagster import AssetExecutionContext, MaterializeResult, MetadataValue, asset
from sqlalchemy import text
from sqlalchemy.orm import Session

from data_forge.pipeline.config_loader import load_active_sprint_languages

logger = logging.getLogger(__name__)

_BATCH_SIZE = 2_000

# 支持 Unicode 词符（字母 + 数字 + 撇号），用于空格分隔语言的分词
_TOKEN_RE = re.compile(r"[\w']+", re.UNICODE)

# 屏蔽极短词（避免单字母"a", "I"产生大量噪音 span）
_MIN_LEMMA_LEN = 2


# ── 词形索引构建 ─────────────────────────────────────────────────────────────

def build_lemma_index(pg_session: Session, lang_id: str) -> dict[str, int]:
    """
    从 PG words 表构建 {lemma_lower: word_id} 词形快速查找字典。

    多义词（同 lemma 多条记录）取 id 最小值（最早入库，通常为质量最高词条）。
    """
    rows = pg_session.execute(
        text("""
            SELECT MIN(id) AS id, LOWER(lemma) AS lemma_lower
            FROM words
            WHERE lang_id = :lang_id
            GROUP BY LOWER(lemma)
        """),
        {"lang_id": lang_id},
    ).all()
    return {row.lemma_lower: row.id for row in rows if len(row.lemma_lower) >= _MIN_LEMMA_LEN}


# ── Span 对齐 ────────────────────────────────────────────────────────────────

def find_spans_space_sep(
    text_str: str,
    lemma_index: dict[str, int],
) -> list[tuple[int, int, int]]:
    """
    空格分隔语言：对 text 分词后逐 Token 查 lemma_index。

    Returns: [(word_id, span_start, span_end), ...]
    """
    results = []
    seen: set[tuple[int, int]] = set()  # 去重：避免同词条多次匹配

    for m in _TOKEN_RE.finditer(text_str):
        token = m.group().lower()
        word_id = lemma_index.get(token)
        if word_id is None:
            continue
        key = (word_id, m.start())
        if key in seen:
            continue
        seen.add(key)
        results.append((word_id, m.start(), m.end()))

    return results


def find_spans_logographic(
    text_str: str,
    lemma_index: dict[str, int],
) -> list[tuple[int, int, int]]:
    """
    表意文字（中日韩等）：按词形长度从大到小做子串搜索。

    最长优先可以减少长词被短子串分解的情况（如「学生」>「学」「生」）。
    已被较长词覆盖的字符区间不再匹配短词。

    Returns: [(word_id, span_start, span_end), ...]
    """
    text_lower = text_str.lower()
    n = len(text_lower)
    covered = bytearray(n)  # 标记已被覆盖的字符位置

    # 按词形长度降序排序（贪心最长优先）
    sorted_lemmas = sorted(lemma_index.items(), key=lambda kv: -len(kv[0]))

    results = []
    for lemma, word_id in sorted_lemmas:
        start = 0
        while True:
            idx = text_lower.find(lemma, start)
            if idx == -1:
                break
            end = idx + len(lemma)
            # 若该区间未被覆盖，记录 span
            if not any(covered[idx:end]):
                results.append((word_id, idx, end))
                for i in range(idx, end):
                    covered[i] = 1
            start = idx + 1

    # 按 span_start 排序，方便 PG 入库
    results.sort(key=lambda t: t[1])
    return results


def find_spans(
    text_str: str,
    lemma_index: dict[str, int],
    word_boundaries: str,
) -> list[tuple[int, int, int]]:
    """统一入口，按 word_boundaries 路由到对应策略。"""
    if word_boundaries == "space":
        return find_spans_space_sep(text_str, lemma_index)
    else:
        return find_spans_logographic(text_str, lemma_index)


# ── mongo 游标迭代 ────────────────────────────────────────────────────────────

def _iter_tatoeba_docs(mongo_col, lang_id: str) -> Iterator[dict]:
    """迭代 tatoeba_raw_{lang_id} 集合的所有文档（使用游标避免内存溢出）。"""
    cursor = mongo_col.find(
        {"lang": lang_id, "text": {"$exists": True, "$ne": ""}},
        {"_id": 1, "text": 1},
        no_cursor_timeout=True,
        batch_size=5_000,
    )
    try:
        yield from cursor
    finally:
        cursor.close()


# ── PG 批量写入 ───────────────────────────────────────────────────────────────

def _upsert_sentences_batch(pg_session: Session, rows: list[tuple]) -> int:
    """
    批量插入 example_sentences，冲突时忽略（idempotent）。

    Columns: (id, lang_id, text, source_name, source_reference)
    其他列（translation_text 等）保持 NULL，由后续富化步骤补充。
    """
    if not rows:
        return 0
    pg_session.execute(
        text("""
            INSERT INTO example_sentences
                (id, lang_id, text, source_name, source_reference)
            VALUES
                (:id, :lang_id, :text, :source_name, :source_reference)
            ON CONFLICT (id) DO NOTHING
        """),
        [
            {
                "id": r[0],
                "lang_id": r[1],
                "text": r[2],
                "source_name": "Tatoeba",
                "source_reference": str(r[0]),  # Tatoeba sentence_id 作为血缘
            }
            for r in rows
        ],
    )
    return len(rows)


def _upsert_links_batch(pg_session: Session, rows: list[tuple]) -> int:
    """
    批量插入 sentence_word_links，冲突时忽略（idempotent）。

    Tuple: (sentence_id, word_id, span_start, span_end)
    """
    if not rows:
        return 0
    pg_session.execute(
        text("""
            INSERT INTO sentence_word_links
                (sentence_id, word_id, span_start, span_end, group_id)
            VALUES
                (:sentence_id, :word_id, :span_start, :span_end, NULL)
            ON CONFLICT (sentence_id, word_id, span_start) DO NOTHING
        """),
        [
            {
                "sentence_id": r[0],
                "word_id": r[1],
                "span_start": r[2],
                "span_end": r[3],
            }
            for r in rows
        ],
    )
    return len(rows)


# ── 核心处理函数（可独立单测）────────────────────────────────────────────────

def process_lang(
    lang_id: str,
    word_boundaries: str,
    mongo_col,
    pg_session: Session,
    log=None,
) -> dict[str, int]:
    """
    处理单一语言的 Tatoeba → PG 转换。

    Returns:
        {"sentences_written": int, "links_written": int, "skipped_no_span": int}
    """
    def _log(msg: str):
        if log:
            log.info(msg)
        else:
            logger.info(msg)

    _log(f"[Tatoeba→PG] {lang_id}: 构建词形索引…")
    lemma_index = build_lemma_index(pg_session, lang_id)
    _log(f"[Tatoeba→PG] {lang_id}: 词形表 {len(lemma_index):,} 条")

    if not lemma_index:
        _log(f"[Tatoeba→PG] {lang_id}: words 表为空，跳过")
        return {"sentences_written": 0, "links_written": 0, "skipped_no_span": 0}

    sentences_written = 0
    links_written = 0
    skipped_no_span = 0

    sent_batch: list[tuple] = []
    link_batch: list[tuple] = []

    for doc in _iter_tatoeba_docs(mongo_col, lang_id):
        tatoeba_id: int = doc["_id"]
        text_str: str = doc["text"]

        spans = find_spans(text_str, lemma_index, word_boundaries)

        if not spans:
            skipped_no_span += 1
            continue  # 无词汇命中，对引擎无用，不写入

        sent_batch.append((tatoeba_id, lang_id, text_str))
        for word_id, span_start, span_end in spans:
            link_batch.append((tatoeba_id, word_id, span_start, span_end))

        # 分批提交
        if len(sent_batch) >= _BATCH_SIZE:
            sentences_written += _upsert_sentences_batch(pg_session, sent_batch)
            links_written += _upsert_links_batch(pg_session, link_batch)
            pg_session.flush()
            sent_batch = []
            link_batch = []

    # 尾批
    if sent_batch:
        sentences_written += _upsert_sentences_batch(pg_session, sent_batch)
        links_written += _upsert_links_batch(pg_session, link_batch)
        pg_session.flush()

    _log(
        f"[Tatoeba→PG] {lang_id}: "
        f"sentences={sentences_written:,} links={links_written:,} skipped={skipped_no_span:,}"
    )
    return {
        "sentences_written": sentences_written,
        "links_written": links_written,
        "skipped_no_span": skipped_no_span,
    }


# ── Dagster @asset ────────────────────────────────────────────────────────────

@asset(
    group_name="transformers",
    required_resource_keys={"mongo", "pg"},
    deps=["tatoeba_extract", "mongo_to_pg_words"],
    description=(
        "Tatoeba 例句 MongoDB → PG 转换器。"
        "为每个词形做字符级 Span 对齐，写入 example_sentences + sentence_word_links。"
        "仅写入命中至少一个词形的例句（无 Span 的句子对引擎无意义）。"
    ),
)
def tatoeba_to_pg(context: AssetExecutionContext) -> MaterializeResult:
    active_langs = load_active_sprint_languages()

    mongo_client = context.resources.mongo.get_client()
    mongo_db = mongo_client["openlex_lake"]

    pg_engine = context.resources.pg.get_engine()

    all_stats: dict[str, Any] = {}

    with Session(pg_engine) as pg_session:
        for lang_conf in active_langs:
            lang_id = lang_conf["lang_id"]
            word_boundaries = lang_conf.get("word_boundaries", "space")

            mongo_col = mongo_db[f"tatoeba_raw_{lang_id}"]
            if mongo_col.estimated_document_count() == 0:
                context.log.info(f"[Tatoeba→PG] {lang_id}: MongoDB 中无数据，跳过")
                all_stats[lang_id] = {"status": "no_mongo_data"}
                continue

            stats = process_lang(
                lang_id=lang_id,
                word_boundaries=word_boundaries,
                mongo_col=mongo_col,
                pg_session=pg_session,
                log=context.log,
            )
            all_stats[lang_id] = stats

        pg_session.commit()

    total_sentences = sum(s.get("sentences_written", 0) for s in all_stats.values())
    total_links = sum(s.get("links_written", 0) for s in all_stats.values())

    return MaterializeResult(
        metadata={
            "total_sentences_written": total_sentences,
            "total_links_written": total_links,
            "per_lang_stats": MetadataValue.json(all_stats),
        }
    )
