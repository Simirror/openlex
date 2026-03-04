# src/wikidata_client.py
import httpx
from tenacity import retry, wait_exponential, stop_after_attempt, retry_if_exception_type
from typing import List, Optional, Tuple
from .schemas import MasterConceptSeed, SourceEnum, ConceptStatus, POSEnum

WIKIDATA_SPARQL_URL = "https://query.wikidata.org/sparql"
BATCH_SIZE = 50  # Wikidata SPARQL 单次 VALUES 条目上限（防止超时/限流）


def _pos_from_hint(pos_hint: Optional[str]) -> Optional[POSEnum]:
    """将 bucket.pos 字符串（如 'NOUN', 'PROPN'）转换为 POSEnum，失败时返回 None。"""
    if not pos_hint:
        return None
    primary = pos_hint.split("/")[0].strip()
    try:
        return POSEnum(primary)
    except ValueError:
        return None


HEADERS = {
    "User-Agent": "OpenLex-SeedBuilder/3.1 (https://github.com/openlex; contact@openlex.dev)",
    "Accept": "application/sparql-results+json"
}


@retry(
    wait=wait_exponential(multiplier=1, min=2, max=30),
    stop=stop_after_attempt(5),
    # 修复：同时覆盖 HTTP 错误、网络超时、连接重置三类场景
    retry=retry_if_exception_type((httpx.HTTPStatusError, httpx.RequestError, httpx.TimeoutException))
)
async def _fetch_batch(client: httpx.AsyncClient, q_nodes: List[str]) -> dict:
    """对单个批次执行 SPARQL 查询，失败时由 tenacity 自动重试"""
    values_str = " ".join([f"wd:{q}" for q in q_nodes])
    query = f"""
    SELECT ?concept ?conceptLabel ?conceptDescription ?emoji ?wordnet ?zhLabel WHERE {{
      VALUES ?concept {{ {values_str} }}
      OPTIONAL {{ ?concept wdt:P487 ?emoji. }}
      OPTIONAL {{ ?concept wdt:P2888 ?wordnet. }}
      OPTIONAL {{ ?concept rdfs:label ?zhLabel . FILTER(lang(?zhLabel) = "zh") }}
      SERVICE wikibase:label {{ bd:serviceParam wikibase:language "en". }}
    }}
    """
    response = await client.get(WIKIDATA_SPARQL_URL, params={"query": query}, headers=HEADERS)
    response.raise_for_status()
    return response.json()


async def fetch_qnodes(
    q_nodes: List[str],
    pos_hint: str | None = None,   # 来自 bucket.pos，如 "NOUN" "PROPN" "ADJ"
) -> Tuple[List[MasterConceptSeed], List[dict]]:
    """
    批量从 Wikidata 提取核心节点，自动分批（每批 BATCH_SIZE 个）。

    pos_hint: 由调用方传入 bucket 配置的词性，注入到每条 MasterConceptSeed。
              Wikidata 本身没有通用词性属性，依赖 bucket YAML 提供语义分类。

    Returns:
        (成功列表, 失败列表)  —— 调用方负责将失败列表写入 DLQ
    """
    if not q_nodes:
        return [], []

    # 将输入分批，防止单次 SPARQL 请求超时
    batches = [q_nodes[i:i + BATCH_SIZE] for i in range(0, len(q_nodes), BATCH_SIZE)]

    raw_items: List[dict] = []
    async with httpx.AsyncClient(timeout=60.0) as client:
        for i, batch in enumerate(batches):
            print(f"  ⏳ 正在处理第 {i + 1}/{len(batches)} 批 ({len(batch)} 个节点)...")
            data = await _fetch_batch(client, batch)
            raw_items.extend(data["results"]["bindings"])

    # 先按 concept_id 聚合所有行（解决笛卡尔积重复行），合并多值字段
    aggregated: dict[str, dict] = {}
    for item in raw_items:
        raw_id = item["concept"]["value"].split("/")[-1]
        if raw_id not in aggregated:
            aggregated[raw_id] = {
                "label":   item.get("conceptLabel", {}).get("value"),
                "desc":    item.get("conceptDescription", {}).get("value"),
                "emoji":   item.get("emoji", {}).get("value"),
                # 保留第一个非 None 的 wordnet_id，防止多行覆盖丢失数据
                "wordnet": item.get("wordnet", {}).get("value"),
                "zh":      item.get("zhLabel", {}).get("value"),
            }
        else:
            # 仅在尚未有值时补充（保留先到者，避免静默覆盖）
            if aggregated[raw_id]["wordnet"] is None:
                aggregated[raw_id]["wordnet"] = item.get("wordnet", {}).get("value")
            if aggregated[raw_id]["emoji"] is None:
                aggregated[raw_id]["emoji"] = item.get("emoji", {}).get("value")
            if aggregated[raw_id]["zh"] is None:
                aggregated[raw_id]["zh"] = item.get("zhLabel", {}).get("value")

    # 组装 Pydantic 模型，失败的推入 DLQ 列表
    success: List[MasterConceptSeed] = []
    failed:  List[dict]              = []

    for raw_id, fields in aggregated.items():
        raw_label   = fields["label"]
        raw_desc    = fields["desc"]
        raw_emoji   = fields["emoji"]
        raw_wordnet = fields["wordnet"]
        raw_zh      = fields["zh"]

        try:
            concept = MasterConceptSeed(
                id=raw_id,
                english_anchor=raw_label if raw_label and raw_label != raw_id else None,
                chinese_anchor=raw_zh or None,
                # 使用 bucket 传入的 pos_hint；Wikidata 无内置词性属性
                universal_pos=_pos_from_hint(pos_hint),
                universal_meaning=raw_desc or None,
                meaning_source=SourceEnum.WIKIDATA if raw_desc else None,
                emoji=raw_emoji,
                wordnet_id=raw_wordnet.split("/")[-1] if raw_wordnet else None,
                curation_status=ConceptStatus.DRAFT,
            )
            success.append(concept)
        except ValueError as e:
            # 拦截脏数据，收集到 DLQ 而非静默丢弃
            failed.append({"id": raw_id, "raw": fields, "error": str(e)})

    return success, failed


def build_lexeme_seeds(
    lexeme_pairs: List[tuple],  # [(L-ID, lemma), ...]
    pos: str,                   # 词性字符串，如 "VERB"、"ADJ"
) -> tuple:
    """
    直接从 Wikidata Lexeme ID + 英文词形构造 MasterConceptSeed，
    无需再二次查询 Wikidata（词形已在发现阶段获得）。
    """
    from .schemas import POSEnum, SourceEnum, ConceptStatus
    success: List[MasterConceptSeed] = []
    failed:  List[dict]              = []
    pos_enum = None
    try:
        pos_enum = POSEnum(pos)
    except ValueError:
        pass  # 未知词性留 None，DRAFT 阶段人工标注

    for lexeme_id, lemma in lexeme_pairs:
        try:
            seed = MasterConceptSeed(
                id=lexeme_id,
                english_anchor=lemma,
                universal_pos=pos_enum,
                universal_meaning=f"{lemma} ({pos.lower() if pos else 'unknown'})",
                meaning_source=SourceEnum.WIKIDATA,
                curation_status=ConceptStatus.DRAFT,
            )
            success.append(seed)
        except ValueError as e:
            failed.append({"id": lexeme_id, "lemma": lemma, "error": str(e)})

    return success, failed