---

#  OpenLex Concepticon 概念层构建大纲 (Operation Concept Backbone)

##  1. 核心目标 (Mission Objectives)

- **权威数据驱动**：以 **Concepticon** 学术跨语言概念图谱作为唯一概念骨架来源，完全取代基于 WordNet/Wikidata SPARQL 的爬取方案。
- **资产化流水线 (Asset-Based Pipeline)**：使用 Dagster SDA 模式，实现从 TSV 解析、语言映射提取、到 Kaikki 模糊补全的全程可追溯性。
- **分层信任模型**：构建 `concepticon 官方映射 (高信任)  Kaikki 模糊对齐 (中信任)  DLQ 死信 (待审核)` 三级质量链。

---

##  2. 数据来源 (Data Sources)

### 主轴：Concepticon 图谱 (Git Submodule)

| 文件路径 | 内容 | 字段 |
| --- | --- | --- |
| `concepticon-data/concepticondata/concepticon.tsv` | 约 3000 条核心概念骨架 | `ID`, `GLOSS`, `SEMANTICFIELD`, `DEFINITION`, `ONTOLOGICAL_CATEGORY`, `REPLACEMENT_ID` |
| `concepticon-data/mappings/map-{iso}.tsv` | 40 种语言的词形草稿映射 | `ID` (Concepticon ID), `GLOSS///word_form`, `PRIORITY` |

**Mapping 文件格式说明**：

```
# map-de.tsv 示例
ID      GLOSS                           PRIORITY
2924    A LITTLE///ein wenig            2
2527    ABILITY///Krafft                1
1741    ABOVE///Über                    1
```

`GLOSS` 列由 `概念英文名///目标语言词形` 组成，`PRIORITY` 越大代表该词形越受权威来源认可（通常来自已出版词典的词条计数）。

**已覆蓋语言列表**（40 种）：
`af, ar, az, ca, cy, da, de, el, en, es, et, fa, fi, fr, ga, ha, he, hu, is, it, ja, ka, la, lb, lt, mr, mt, nl, no, pl, pt, ru, sk, sr, sv, tr, uk, vi, wo, xh, zh`

**局限性**：映射文件覆蓋率不完整（部分概念仅有少数语言的对应词），需后续 Kaikki 数据扩充。

---

##  3. 数据生命周期 (Data Lifecycle)

### 阶段 A：概念骨架加载 (Concept Backbone Ingestion)

**Asset: `concepticon_master_concepts`**

- 解析 `concepticon.tsv`，过滤掉 `REPLACEMENT_ID` 不为空（已废弃）的条目。
- 主键格式：`CICON_{ID}`（如 `CICON_2`），满足 DBML `CHECK` 约束。
- 本体类型到词性的映射：
  - `Person/Thing`  `NOUN`
  - `Action/Process`  `VERB`
  - `Property`  `ADJ`
  - `Other`  `X`
- 双写目标：
  1. PostgreSQL `master_concepts` 表（权威真理中心）
  2. Meilisearch `concepts` 索引（供 C 阶段模糊搜索的罗盘）

### 阶段 B：语言映射提取 (Mapping Extraction)

**Asset: `concepticon_lang_seed`**

- 遍历 `map-{iso}.tsv` 文件（以 `forge_config.yaml` 中 `target_languages` 为过滤条件）。
- 解析 `GLOSS///word_form` 字段，提取词形（`word_form`）。
- **优先级合并策略**：同一 `(concept_id, lang)` 下若有多个词形，取 `PRIORITY` 最大值的词形作为主词形写入 `concept_word_links`；其余词形进入 `aliases` 字段。
- `confidence_score` = `min(PRIORITY / 10.0, 1.0)`（归一化）。
- `aligned_by = 'concepticon_mapping'`。

### 阶段 C：Kaikki 模糊补全 (Gap Filling via Kaikki)

**Asset: `concepticon_kaikki_alignment`** _(依赖 kaikki_pg_warehouse 完成后执行)_

- 查询 PG，找出在目标语言中**尚无** `concept_word_links` 记录的概念（覆蓋率缺口）。
- 对每个缺口概念，用其 `GLOSS`（英文）作为查询词在 Meilisearch `concepts` 索引中模糊检索。
- 再将检索到的 `concept_id` 与 Kaikki 入仓的 `words` 表做关联（通过 `lemma` 匹配）。
- **置信度门槛**：Meilisearch 对齐分 `>= 0.7` 方可写入，否则踢入 DLQ（`unresolved_alignments` 表）。
- `aligned_by = 'meilisearch_bot'`，`confidence_score` 直接使用对齐分。

---

##  4. PG 表写入映射

| 阶段 | 写入表 | 说明 |
| --- | --- | --- |
| A | `master_concepts` | Concepticon 骨架，`concept_id = 'CICON_{ID}'` |
| A | Meilisearch `concepts` | 供 C 阶段模糊搜索 |
| B | `concept_word_links` | 官方 mapping 词形，高置信度 |
| C | `concept_word_links` | Kaikki 补全词形，中置信度 |
| C (失败) | `unresolved_alignments` | 对齐分 < 0.7 的孤儿 |

---

##  5. 边界与降级策略 (Edge Cases & Fallbacks)

| 场景 | 处理策略 |
| --- | --- |
| Mapping 文件缺失某语言 | 跳过该语言，记录 warning，不阻断流水线 |
| `REPLACEMENT_ID` 不为空 | 完全跳过该概念（已废弃），不写入任何表 |
| 同一词形对应多个概念 | 写入所有概念链接，`confidence_score` 各自独立 |
| Kaikki 对齐分 < 0.7 | 踢入 `unresolved_alignments`，等待人工或后续 LLM 辅助审核 |
| Meilisearch 不可用 | 阶段 C 整体跳过，流水线不阻断，记录 skip 统计 |

---

##  6. 技术栈

| 组件 | 选型 | 作用 |
| --- | --- | --- |
| **概念数据源** | Concepticon (Git Submodule) | 约 3000 个学术级跨语言概念图谱 |
| **包管理** | `uv` | 极速依赖解析，管理 Workspace 链接 |
| **编排引擎** | Dagster SDA | 资产驱动的数据流控制与血缘监控 |
| **校验层** | Pydantic 2.0 | 对 TSV 解析结果执行严格的结构与枚举校验 |
| **模糊对齐** | Meilisearch | Kaikki 补全阶段的跨语言语义搜索罗盘 |
| **数据落地** | SQLAlchemy 2.0 + PostgreSQL | 生产级 Upsert，主键冲突幂等处理 |

---