# seed_builder/seed_builder/matrix_runner.py
"""
矩阵执行器：读取 QuotaMatrix，按策略逐 bucket 执行，返回统一摘要。

策略路由：
  sparql_shallow   → discover_qnodes_for_bucket → fetch_qnodes（富化）
  hybrid_curation  → sparql_shallow + fallback_file 补差
  manual_curation  → 加载本地 JSON，跳过 Wikidata
  script_generated → generate_number_qnodes（数字体系）

strict_quota 语义：
  True  → 产出 < 配额时立刻抛出 StrictQuotaError，熔断整条流水线
  False → 缺口记入 buffer_pool，流水线继续
"""
import asyncio
import json
import logging
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .quota_loader import BucketConfig, BucketStrategy, QuotaMatrix
from .schemas import MasterConceptSeed, POSEnum, SourceEnum, ConceptStatus
from .sparql_discoverer import discover_qnodes_for_bucket, generate_number_qnodes, discover_lexemes_for_bucket
from .wikidata_client import fetch_qnodes
from .scorer import apply_principle_c
from .corpus.subtlex_loader import load_subtlex, SubtlexEntry
from .corpus.cefr_loader import load_cefr, CefrEntry

logger = logging.getLogger(__name__)

# 全局语料库缓存：同路径只加载一次
_subtlex_cache: Dict[str, Dict[str, SubtlexEntry]] = {}
_cefr_cache:    Dict[str, Dict[str, CefrEntry]]    = {}


# ---------------------------------------------------------------------------
# 自定义异常
# ---------------------------------------------------------------------------
class StrictQuotaError(RuntimeError):
    """strict_quota=True 的 bucket 产出不足时抛出，触发 Dagster 熔断。"""


# ---------------------------------------------------------------------------
# 结果数据类
# ---------------------------------------------------------------------------
@dataclass
class BucketResult:
    bucket_name:  str
    quota:        int
    produced:     int
    shortfall:    int
    concepts:     List[MasterConceptSeed] = field(default_factory=list)
    failed:       List[dict]              = field(default_factory=list)


@dataclass
class MatrixRunResult:
    total_target:   int
    total_produced: int
    total_failed:   int
    buffer_pool:    int
    bucket_results: List[BucketResult] = field(default_factory=list)

    @property
    def success_rate(self) -> float:
        return self.total_produced / self.total_target if self.total_target else 0.0


# ---------------------------------------------------------------------------
# 工具函数
# ---------------------------------------------------------------------------
def _pos_from_str(pos_str: str) -> POSEnum | None:
    """YAML pos 字段 → POSEnum。复合词性（如 'ADP/CCONJ'）取第一个。"""
    primary = pos_str.split("/")[0].strip()
    try:
        return POSEnum(primary)
    except ValueError:
        return None


def _load_manual_json(path: Path, bucket: BucketConfig) -> List[MasterConceptSeed]:
    """
    从本地 JSON/JSONL 文件加载 MasterConceptSeed 列表。
    若 JSON 缺少 universal_pos，用 bucket.pos 兜底填充。
    """
    text = path.read_text(encoding="utf-8").strip()
    raw_list = json.loads(text) if text.startswith("[") else [
        json.loads(line) for line in text.splitlines() if line.strip()
    ]
    pos = _pos_from_str(bucket.pos)
    results = []
    for raw in raw_list:
        if "universal_pos" not in raw and pos:
            raw["universal_pos"] = pos.value
        try:
            results.append(MasterConceptSeed(**raw))
        except Exception:
            pass
    return results


def _best_subtlex_rank_for_label(label: str, subtlex: Dict[str, "SubtlexEntry"]) -> int:
    """
    在多词标签中查找 SUBTLEX 频率最高（rank 最小）的单词。
    未找到任何词时返回 999_999（排到最末）。

    例：'domestic dog' → min(rank('domestic'), rank('dog')) → rank('dog')=150 胜出
    """
    import re
    tokens = re.split(r"[\s\-,;./()]+", label.lower())
    best = 999_999
    for tok in tokens:
        tok = tok.strip("\"'")
        if len(tok) < 2:
            continue
        entry = subtlex.get(tok)
        if entry and entry.frequency_rank < best:
            best = entry.frequency_rank
    return best


# ---------------------------------------------------------------------------
# 策略实现
# ---------------------------------------------------------------------------
async def _exec_sparql_shallow(
    bucket: BucketConfig,
) -> Tuple[List[MasterConceptSeed], List[dict]]:
    if bucket.is_wordnet_placeholder:
        return [], [{
            "id": "WORDNET_PLACEHOLDER", "bucket": bucket.name,
            "error": f"sparql_base '{bucket.sparql_base}' 是占位符，需人工配置 fallback_file"
        }]
    # 当 subtlex_file 配置时，多抓候选词供过滤排序用（6× 而非默认 3×）
    subtlex_path = bucket.resolve_subtlex_path() if bucket.subtlex_file else None
    use_subtlex_rerank = subtlex_path and subtlex_path.exists()
    fetch_quota = bucket.quota * (6 if use_subtlex_rerank else 1)

    try:
        q_nodes = await discover_qnodes_for_bucket(
            sparql_base=bucket.sparql_base,
            quota=fetch_quota,
            require_emoji=bucket.require_emoji,
            rank_principle=bucket.rank_principle,    # A/B 原则路由
        )
    except Exception as e:
        # 解包 tenacity.RetryError 拿到真实异常
        from tenacity import RetryError
        root = e.last_attempt.exception() if isinstance(e, RetryError) else e
        root_type = type(root).__name__
        root_msg = str(root)[:200]
        err_msg = f"[{root_type}] {root_msg}"
        print(f"    ❌ SPARQL 最终失败: {err_msg}")
        return [], [{
            "id": "SPARQL_ERROR", "bucket": bucket.name,
            "error": err_msg,
            "sparql_base": bucket.sparql_base[:150] if bucket.sparql_base else None,
        }]

    if not q_nodes:
        return [], [{"id": "NO_RESULTS", "bucket": bucket.name, "error": "SPARQL 发现查询返回零结果"}]

    # 取全部候选 Q-Node 富化（SUBTLEX 后再截断至配额）
    all_concepts, failed = await fetch_qnodes(q_nodes, pos_hint=bucket.pos)

    # ── SUBTLEX 标签重排：把英文标签是常见词的概念排到最前面 ────────────────
    if use_subtlex_rerank:
        subtlex_key = str(subtlex_path)
        if subtlex_key not in _subtlex_cache:
            logger.info("[sparql_shallow] 加载 SUBTLEX: %s", subtlex_path)
            _subtlex_cache[subtlex_key] = load_subtlex(subtlex_path)
        subtlex_table = _subtlex_cache[subtlex_key]

        def _sort_key(s: MasterConceptSeed) -> int:
            label = (s.english_anchor or "").strip()
            if not label:
                return 999_999
            return _best_subtlex_rank_for_label(label, subtlex_table)

        all_concepts.sort(key=_sort_key)
        logger.info(
            "[sparql_shallow] SUBTLEX 重排后前 5: %s",
            [s.english_anchor for s in all_concepts[:5]]
        )

    return all_concepts[: bucket.quota], failed


async def _exec_hybrid_curation(
    bucket: BucketConfig,
) -> Tuple[List[MasterConceptSeed], List[dict]]:
    concepts: List[MasterConceptSeed] = []
    failed:   List[dict]              = []

    # Step 1：先跑 SPARQL（如果 sparql_base 有效）
    if bucket.sparql_base and not bucket.is_wordnet_placeholder:
        concepts, failed = await _exec_sparql_shallow(bucket)

    shortfall = bucket.quota - len(concepts)

    # Step 2：fallback_file 补差
    if shortfall > 0:
        fb_path = bucket.resolve_fallback_path()
        if fb_path and fb_path.exists():
            manual = _load_manual_json(fb_path, bucket)
            concepts.extend(manual[:shortfall])
        else:
            failed.append({
                "id": "FALLBACK_MISSING", "bucket": bucket.name,
                "error": f"fallback_file 不存在: {fb_path}，缺口 {shortfall} 无法补偿"
            })

    return concepts, failed


async def _exec_manual_curation(
    bucket: BucketConfig,
) -> Tuple[List[MasterConceptSeed], List[dict]]:
    fb_path = bucket.resolve_fallback_path()
    if not fb_path or not fb_path.exists():
        return [], [{"id": "FALLBACK_MISSING", "bucket": bucket.name,
                     "error": f"manual_curation 文件不存在: {fb_path}"}]
    return _load_manual_json(fb_path, bucket), []


async def _exec_script_generated(
    bucket: BucketConfig,
) -> Tuple[List[MasterConceptSeed], List[dict]]:
    lex_ids = await generate_number_qnodes()
    pos = _pos_from_str(bucket.pos)
    concepts = []
    for lex_id in lex_ids[: bucket.quota]:
        try:
            concepts.append(MasterConceptSeed(
                id=lex_id,
                universal_pos=pos,
                curation_status=ConceptStatus.DRAFT,
            ))
        except Exception:
            pass
    return concepts, []


# ---------------------------------------------------------------------------
# 主调度入口
# ---------------------------------------------------------------------------
async def _exec_lexeme_sparql(
    bucket: BucketConfig,
) -> Tuple[List[MasterConceptSeed], List[dict]]:
    """
    策略：lexeme_sparql — 在 Wikidata Lexeme 命名空间查词目，直接从词形构造 Seed。
    bucket.sparql_base 须填写词性类目 Q-ID（如 Q24905=动词 / Q34698=形容词）。

    当 rank_principle == "C" 时，自动对词形列表应用 SUBTLEX 过滤功能。
    """
    pos_cat_qid = (bucket.sparql_base or "").strip()
    language_qid = "Q1860"   # 英语（暂时硬编码；后续可在 YAML 中扩展 lexeme_language 字段）
    try:
        pairs = await discover_lexemes_for_bucket(pos_cat_qid, language_qid, bucket.quota)
    except Exception as e:
        return [], [{"bucket": bucket.name, "error": f"[{type(e).__name__}] {str(e)[:200]}"}]

    # ── 原则 C：SUBTLEX 过滤 ───────────────────────────────────
    if bucket.rank_principle == "C":
        subtlex_path = bucket.resolve_subtlex_path()
        if subtlex_path:
            cache_key = str(subtlex_path)
            if cache_key not in _subtlex_cache:
                logger.info("[Runner] 加载 SUBTLEX: %s", subtlex_path)
                _subtlex_cache[cache_key] = load_subtlex(subtlex_path)
            subtlex = _subtlex_cache[cache_key]
        else:
            subtlex = {}
            logger.warning("[Runner] rank_principle=C 但无 subtlex_file，降级为直接截断")

        # ── CEFR 二级过滤（可选）：只保留出现在 CEFR-J 词表中的词 ──
        cefr_path = bucket.resolve_cefr_path()
        if cefr_path:
            cefr_key = str(cefr_path)
            if cefr_key not in _cefr_cache:
                logger.info("[Runner] 加载 CEFR-J: %s", cefr_path)
                _cefr_cache[cefr_key] = load_cefr(cefr_path)
            cefr = _cefr_cache[cefr_key]
            before_cefr = len(pairs)
            pairs = [(lid, lemma) for lid, lemma in pairs if lemma.lower() in cefr]
            print(f"    📚 [CEFR-J] 过滤: {before_cefr} → {len(pairs)} 词（仅保留词表内词汇）")

        filtered_lemmas = apply_principle_c(pairs, subtlex, bucket.quota)
        print(f"    📊 [原则C] SUBTLEX 过滤: {len(pairs)} → {len(filtered_lemmas)} 词")
        pairs = filtered_lemmas

    from .wikidata_client import build_lexeme_seeds
    concepts, failed = build_lexeme_seeds(pairs, bucket.pos)
    return concepts[: bucket.quota], failed


async def run_matrix(matrix: QuotaMatrix) -> MatrixRunResult:
    """
    按顺序执行所有 bucket，处理 strict_quota 熔断与 buffer_pool 统计。
    """
    result = MatrixRunResult(
        total_target=matrix.total_target,
        total_produced=0,
        total_failed=0,
        buffer_pool=0,
    )

    STRATEGY_MAP = {
        BucketStrategy.SPARQL_SHALLOW:   _exec_sparql_shallow,
        BucketStrategy.HYBRID_CURATION:  _exec_hybrid_curation,
        BucketStrategy.MANUAL_CURATION:  _exec_manual_curation,
        BucketStrategy.SCRIPT_GENERATED: _exec_script_generated,
        BucketStrategy.LEXEME_SPARQL:    _exec_lexeme_sparql,
    }

    for bucket in matrix.all_buckets:
        print(f"  ⚙️  [{bucket.name}] 配额={bucket.quota} 策略={bucket.strategy.value}")

        executor = STRATEGY_MAP.get(bucket.strategy)
        if not executor:
            concepts, failed = [], [{"error": f"未知策略: {bucket.strategy}"}]
        else:
            concepts, failed = await executor(bucket)

        produced  = len(concepts)
        shortfall = max(0, bucket.quota - produced)

        if bucket.strict_quota and shortfall > 0:
            raise StrictQuotaError(
                f"🔴 严格配额熔断！[{bucket.name}] 应产出 {bucket.quota}，"
                f"实际 {produced}，缺口 {shortfall}。"
                f"请检查 fallback_file 或 SPARQL 配置后重试。"
            )

        if shortfall > 0:
            result.buffer_pool += shortfall
            print(f"    ⚠️  缺口 {shortfall}，转入 buffer_pool（当前池={result.buffer_pool}）")

        result.bucket_results.append(BucketResult(
            bucket_name=bucket.name,
            quota=bucket.quota,
            produced=produced,
            shortfall=shortfall,
            concepts=concepts,
            failed=failed,
        ))
        result.total_produced += produced
        result.total_failed   += len(failed)
        print(f"    ✅ 产出 {produced}/{bucket.quota}，DLQ {len(failed)} 个")

        # SPARQL 类 bucket 间加延迟，避免 Wikidata 429 限速
        if bucket.strategy in (BucketStrategy.SPARQL_SHALLOW, BucketStrategy.HYBRID_CURATION):
            await asyncio.sleep(2)

    return result
