"""
sparql.py
封装对 Wikidata SPARQL Endpoint 的批量请求，带重试与速率控制。
"""
import time
import httpx
from typing import List

SPARQL_URL = "https://query.wikidata.org/sparql"
BATCH_SIZE = 50  # 每批最多 50 个 QID，防止超时
RETRY_TIMES = 4
RETRY_DELAY = 3.0  # 秒

HEADERS = {
    "User-Agent": "SiimConceptValidator/1.0 (openlex-project; contact@openlex.dev)",
    "Accept": "application/sparql-results+json",
}


def _sparql_request(query: str) -> List[dict]:
    """执行单次 SPARQL 请求，返回 bindings 列表；失败时重试。"""
    for attempt in range(1, RETRY_TIMES + 1):
        try:
            with httpx.Client(timeout=60.0) as client:
                resp = client.get(SPARQL_URL, params={"query": query}, headers=HEADERS)
                resp.raise_for_status()
                return resp.json()["results"]["bindings"]
        except (httpx.HTTPStatusError, httpx.RequestError, httpx.TimeoutException) as e:
            if attempt == RETRY_TIMES:
                raise
            wait = RETRY_DELAY * attempt
            print(f"  [SPARQL] 请求失败({e})，{wait:.0f}s 后重试 ({attempt}/{RETRY_TIMES})")
            time.sleep(wait)
    return []


def query_labels(qids: List[str]) -> dict[str, dict]:
    """
    批量查询 Wikidata 标签（en / zh）及 en 别名。
    返回: { "Q123": {"en_label": ..., "zh_label": ..., "en_aliases": [...]} }
    """
    result: dict[str, dict] = {}

    batches = [qids[i : i + BATCH_SIZE] for i in range(0, len(qids), BATCH_SIZE)]
    for batch in batches:
        values_str = " ".join(f"wd:{q}" for q in batch)
        query = f"""
SELECT ?item ?enLabel ?zhLabel (GROUP_CONCAT(DISTINCT ?alias; SEPARATOR="|") AS ?aliases) WHERE {{
  VALUES ?item {{ {values_str} }}
  OPTIONAL {{ ?item rdfs:label ?enLabel . FILTER(lang(?enLabel) = "en") }}
  OPTIONAL {{ ?item rdfs:label ?zhLabel . FILTER(lang(?zhLabel) = "zh") }}
  OPTIONAL {{ ?item skos:altLabel ?alias  . FILTER(lang(?alias)  = "en") }}
}}
GROUP BY ?item ?enLabel ?zhLabel
"""
        rows = _sparql_request(query)
        for row in rows:
            qid = row["item"]["value"].split("/")[-1]
            result[qid] = {
                "en_label": row.get("enLabel", {}).get("value", ""),
                "zh_label": row.get("zhLabel", {}).get("value", ""),
                "en_aliases": [a for a in row.get("aliases", {}).get("value", "").split("|") if a],
            }
        time.sleep(0.3)  # 礼貌性限速

    return result


def query_p31_types(qids: List[str]) -> dict[str, List[str]]:
    """
    批量查询每个 QID 的 P31 (instance of) + P279 (subclass of) 类型 QID 列表。
    返回: { "Q123": ["Q456", "Q789", ...] }
    """
    result: dict[str, List[str]] = {q: [] for q in qids}

    batches = [qids[i : i + BATCH_SIZE] for i in range(0, len(qids), BATCH_SIZE)]
    for batch in batches:
        values_str = " ".join(f"wd:{q}" for q in batch)
        query = f"""
SELECT DISTINCT ?item ?type WHERE {{
  VALUES ?item {{ {values_str} }}
  {{ ?item wdt:P31 ?type. }}
  UNION
  {{ ?item wdt:P279 ?type. }}
}}
"""
        rows = _sparql_request(query)
        for row in rows:
            qid = row["item"]["value"].split("/")[-1]
            type_qid = row["type"]["value"].split("/")[-1]
            result.setdefault(qid, []).append(type_qid)
        time.sleep(0.3)

    return result
