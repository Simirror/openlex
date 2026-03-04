---

# 🌌 OpenLex Seed Builder 重构大纲 (Operation Forge Alpha)

## 🎯 1. 核心目标 (Mission Objectives)

- **资源驱动 (Resource-Driven)**：废弃单纯的爬虫模式，改以 WordNet 3.1 和
  CEFR/SUBTLEX 语料库作为核心“种子源”。
- **资产化流水线 (Asset-Based Pipeline)**：使用 Dagster SDA
  模式，实现数据从资源加载、清洗、对齐到入库的全程可追溯性。

---

## 🧬 2. 数据生命周期 (Data Lifecycle)

### 第一阶段：资源摄入 (Ingestion)

- **Asset 1: CEFR_Lexicon** - 加载包含单词难度（A1-C2）和 SUBTLEX 词频排名的
  CSV。
- **Asset 2: WordNet_Supersenses** - 加载 WordNet 3.1 的 45
  个语义分类映射（Lexnames）。

### 第二阶段：矩阵合成 (Synthesis)

- **Asset 3: Cultivated_Seeds**
- **碰撞逻辑**：执行 Inner Join，确保只有“在语料库中有难度定义”且“在 WordNet
  中有清晰分类”的词汇进入候选。
- **配额算法**：依据 WordNet 45 个分类及其在 A1-B2 语境下的真实分布，自动计算各
  Bucket 的配额（Quota）。
- **防御逻辑**：使用 Pydantic 拦截不符合词性枚举（PosEnum）的脏数据。
- **输出格式**：生成标准化的 YAML，包含目标概念数量，每种子类的精确配额。

### 第三阶段：实体对齐 (Alignment)

- **Asset 4: Wikidata_Enrichment**
- 根据生成的矩阵，对每个词汇执行受控的 SPARQL 查询，获取对应的 Wikidata 实体
  ID（Q-ID）。
- **抓取原则**：
- 原则 A：跨语言普适度 (wikibase:sitelinks)

机制：统计该 Q-Node 在多少种语言的维基百科中有独立条目。

适用战区：领域 1（专有名词）。比如“核心国家”、“大洲与大洋”。sitelinks
越高，证明该概念在全球认知中越基础。

- 原则 B：本体信息丰富度 (wikibase:statements)

机制：统计该 Q-Node 拥有的属性声明数量（有多少条三元组边连着它）。

适用战区：领域 2（具象实体名词）。比如“食物与饮品”、“动物”。如果一个苹果品种只有
2 个声明，它就是生僻词；而真正的概念“苹果
(Q89)”拥有上百个声明（包含质量、产地、emoji、颜色等）。

- 原则 C：真实世界语料词频 (SUBTLEX frequency_rank)

机制：这是我们在 design.md 中明确引入的战术辅助外挂——真实世界字幕词频排序！在
schema_openlex_sdk_v3.2.dbml 的 words 表中，它对应着不可侵犯的 frequency_rank
字段。

适用战区：领域 4（动作与状态） 和 领域
5（描述与修饰）。动词和形容词在百科里的词条（sitelinks）极少，绝不能用 A 和 B
来排。必须抓取足够大的候选池后，在 Python 内存里用 SUBTLEX 词频表进行 Left
Join，取 rank 值最小（词频最高）的前 N 个！

### 第四阶段：成品生成 (Generation)

- **生成物**：最终输出一个 JSONL 文件，其数据结构符合master_concept_forge.dbml的结构


---

## 🛠️ 4. 技术栈升级 (Tech Stack)

| 组件         | 选型             | 作用                                  |
| ------------ | ---------------- | ------------------------------------- |
| **包管理**   | `uv`             | 极速依赖解析，管理本地 Workspace 链接 |
| **编排引擎** | `Dagster`        | 资产驱动的数据流控制，监控数据质量    |
| **数据建模** | `SQLAlchemy 2.0` | 生产级 ORM，支持强类型检查            |
| **校验层**   | `Pydantic 2.0`   | 高性能 Rust 后端的 Python 数据校验    |
| **外部资源** | `WordNet 3.1`    | 提供工业标准的语义分类                |

---

