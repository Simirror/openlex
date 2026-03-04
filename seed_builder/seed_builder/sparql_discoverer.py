# seed_builder/seed_builder/sparql_discoverer.py
"""
SPARQL 节点发现层：给定 YAML bucket 的 sparql_base 片段，
向 Wikidata 查询候选 Q-Node，按全球 Sitelink 知名度降序，溢出抓取 3 倍配额，
供后续 wikidata_client.fetch_qnodes 富化使用。

⚠️  SPARQL 性能注意事项：
    - 避免 wdt:P279*（传递闭包）——在 Wikidata 上极慢，必然超时
    - 使用直接 wdt:P31（实例关系），查询在 1-5 秒内完成
    - emoji 过滤（P487 先行）：全库约 5000 条，选择性极强可前置
"""
import traceback
import httpx
from tenacity import (
    retry, wait_exponential, stop_after_attempt,
    retry_if_exception_type, before_sleep_log,
)
import logging
from typing import List

logger = logging.getLogger(__name__)
logging.basicConfig(level=logging.INFO, format="    [SPARQL] %(message)s")

WIKIDATA_SPARQL_URL = "https://query.wikidata.org/sparql"
DISCOVERY_MULTIPLIER = 3   # 多抓倍数，为 Pydantic 校验淘汰留余量
SPARQL_TIMEOUT = 90.0      # 秒；纯 P31 查询 1-5s 内完成，留足余量

HEADERS = {
    "User-Agent": "OpenLex-SeedBuilder/3.1 (https://github.com/openlex; contact@openlex.dev)",
    "Accept": "application/sparql-results+json",
}


def _log_retry(retry_state) -> None:
    exc = retry_state.outcome.exception()
    exc_type = type(exc).__name__
    attempt = retry_state.attempt_number
    print(f"    ⚠️  SPARQL 第 {attempt} 次失败 [{exc_type}]：{exc}，{retry_state.next_action.sleep:.1f}s 后重试...")


@retry(
    wait=wait_exponential(multiplier=2, min=3, max=60),
    stop=stop_after_attempt(3),
    retry=retry_if_exception_type(
        (httpx.HTTPStatusError, httpx.RequestError, httpx.TimeoutException)
    ),
    before_sleep=_log_retry,
)
async def _run_sparql(
    client: httpx.AsyncClient,
    sparql_base: str,
    limit: int,
    require_emoji: bool,
    rank_principle: str = "A",           # "A"=sitelinks  "B"=statements
) -> List[str]:
    """
    执行单次 SPARQL 发现查询，返回 Q-Node 字符串列表（如 ['Q144', 'Q146']）。
    sparql_base 是 YAML 中的 WHERE 子句片段，直接嵌入 SELECT 模板。

    原则 A（默认）：ORDER BY DESC(?sl)  基于 sitelinks（跨语言知名度）
    原则 B：        ORDER BY DESC(?stmts) 基于 statements（本体信息丰富度）

    性能规则：sparql_base 不得含 wdt:P279*（传递闭包），只用 wdt:P31。
    """
    if require_emoji:
        # P487（emoji）全库仅约 5000 条，放首位作起点，再与 P31 相交
        query = f"""
SELECT DISTINCT ?concept WHERE {{
  ?concept wdt:P487 [] .
  {sparql_base} .
}}
LIMIT {limit}
"""
    elif rank_principle == "B":
        # 原则 B：按 wikibase:statements 降序——statements 越多，概念越成熟通用
        query = f"""
SELECT DISTINCT ?concept ?stmts WHERE {{
  {sparql_base} .
  OPTIONAL {{ ?concept wikibase:statements ?stmts . }}
}}
ORDER BY DESC(?stmts)
LIMIT {limit}
"""
    else:
        # 原则 A（默认）：按 wikibase:sitelinks 降序——sitelinks 越多，全球认知度越高
        query = f"""
SELECT DISTINCT ?concept ?sl WHERE {{
  {sparql_base} .
  OPTIONAL {{ ?concept wikibase:sitelinks ?sl . }}
}}
ORDER BY DESC(?sl)
LIMIT {limit}
"""
    print(f"    🔍 发送查询 [原则{rank_principle}] (limit={limit})：{sparql_base[:120]}{'...' if len(sparql_base) > 120 else ''}")
    resp = await client.get(WIKIDATA_SPARQL_URL, params={"query": query}, headers=HEADERS)
    if resp.status_code == 429:
        retry_after = int(resp.headers.get("Retry-After", "10"))
        print(f"    ⚠️  Wikidata 限速 429，等待 {retry_after}s")
        import asyncio; await asyncio.sleep(retry_after)
        resp.raise_for_status()
    resp.raise_for_status()
    results = resp.json()["results"]["bindings"]
    print(f"    ✅ SPARQL 返回 {len(results)} 条原始结果")
    return [
        item["concept"]["value"].split("/")[-1]
        for item in results
    ]


async def discover_qnodes_for_bucket(
    sparql_base: str,
    quota: int,
    require_emoji: bool = False,
    rank_principle: str = "A",           # "A"=sitelinks（默认）  "B"=statements
) -> List[str]:
    """
    对外接口：给定 sparql_base 和配额，返回候选 Q-Node 列表（溢出抓取）。
    rank_principle 控制 Wikidata 内部排序策略，对应设计文档三原则中的 A 和 B。
    """
    async with httpx.AsyncClient(timeout=SPARQL_TIMEOUT) as client:
        return await _run_sparql(
            client, sparql_base, quota * DISCOVERY_MULTIPLIER,
            require_emoji, rank_principle,
        )


async def discover_lexemes_for_bucket(
    pos_category_qid: str,   # Wikidata 词性类目 Q-ID，如 Q24905（动词）
    language_qid: str,       # Wikidata 语言 Q-ID，如 Q1860（英语）
    quota: int,
) -> List[tuple]:
    """
    在 Wikidata Lexeme 命名空间中查找词目（LexicalEntry），返回 (L-ID, lemma) 列表。

    结果直接含英语词形，无需再二次 fetch_qnodes 富化。
    语发现不依赖 P31/P279，不会传递闭包超时。
    """
    limit = quota * DISCOVERY_MULTIPLIER
    query = f"""
PREFIX ontolex: <http://www.w3.org/ns/lemon/ontolex#>
PREFIX dct: <http://purl.org/dc/terms/>
SELECT DISTINCT ?concept ?lemma WHERE {{
  ?concept a ontolex:LexicalEntry ;
           wikibase:lexicalCategory wd:{pos_category_qid} ;
           dct:language wd:{language_qid} ;
           wikibase:lemma ?lemma .
  FILTER(lang(?lemma) = "en")
}} ORDER BY ?lemma LIMIT {limit}
"""
    print(f"    🔍 Lexeme 查询 pos={pos_category_qid} lang={language_qid} (limit={limit})")
    async with httpx.AsyncClient(timeout=SPARQL_TIMEOUT) as client:
        resp = await client.get(WIKIDATA_SPARQL_URL, params={"query": query}, headers=HEADERS)
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", "10"))
            print(f"    ⚠️  Lexeme 发现 429 限速，等待 {retry_after}s")
            import asyncio; await asyncio.sleep(retry_after)
            resp.raise_for_status()
        resp.raise_for_status()
        results = resp.json()["results"]["bindings"]
        pairs = [
            (
                item["concept"]["value"].split("/")[-1],  # L12345
                item["lemma"]["value"]
            )
            for item in results
        ]
        print(f"    ✅ Lexeme 发现 {len(pairs)} 条词目")
        return pairs


async def generate_number_qnodes() -> List[str]:
    """
    脚本策略：生成数字体系的 LEX_ 自定义 ID，完全离线，不调 Wikidata。
    覆盖：0-20 全写、30-100 逢十、大数单位、第一~第十序数词，约 50 个。
    """
    ids: List[str] = []
    for n in range(0, 21):
        ids.append(f"LEX_NUM_{n}")
    for n in range(30, 101, 10):
        ids.append(f"LEX_NUM_{n}")
    # 注意：range(30,101,10) 已包含 100，此处大数从 1000 起，避免重复
    for label in ["1000", "10000", "1000000", "10000000"]:
        ids.append(f"LEX_NUM_{label}")
    # 补充分数与常用大数，凑足与配额对齐的 50 个
    for label in ["200", "500", "HALF", "QUARTER", "THIRD"]:
        ids.append(f"LEX_NUM_{label}")
    for n in range(1, 13):  # 序数词扩展至第 12（覆盖月份语境）
        ids.append(f"LEX_ORD_{n}")
    return ids  # 精确 50 个：0-20(21) + 30-100/10(8) + 大数(4) + 补充(5) + 序数词1-12(12)
