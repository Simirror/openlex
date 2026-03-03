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
from dataclasses import dataclass, field
from pathlib import Path
from typing import List, Tuple

from .quota_loader import BucketConfig, BucketStrategy, QuotaMatrix
from .schemas import MasterConceptSeed, POSEnum, SourceEnum, ConceptStatus
from .sparql_discoverer import discover_qnodes_for_bucket, generate_number_qnodes, discover_lexemes_for_bucket
from .wikidata_client import fetch_qnodes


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
    try:
        q_nodes = await discover_qnodes_for_bucket(
            sparql_base=bucket.sparql_base,
            quota=bucket.quota,
            require_emoji=bucket.require_emoji,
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

    return await fetch_qnodes(q_nodes[: bucket.quota])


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
    """
    pos_cat_qid = (bucket.sparql_base or "").strip()
    language_qid = "Q1860"   # 英语（暂时硬编码；后续可在 YAML 中扩展 lexeme_language 字段）
    try:
        pairs = await discover_lexemes_for_bucket(pos_cat_qid, language_qid, bucket.quota)
        from .wikidata_client import build_lexeme_seeds
        concepts, failed = build_lexeme_seeds(pairs, bucket.pos)
        return concepts[: bucket.quota], failed
    except Exception as e:
        return [], [{"bucket": bucket.name, "error": f"[{type(e).__name__}] {str(e)[:200]}"}]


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
