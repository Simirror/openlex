
---

# 🌌 OpenLex v3.2 终极架构与工程大纲 (The Master Blueprint)

💡 **千锤百炼，这就是 OpenLex v3.2 的终极形态。** 经过我们在业务逻辑、边缘计算、数据治理和底层编译原理上的极限拉扯，这份文档已经褪去了所有“想当然”的学术理想，成为了一份真正可以直接指导数万行代码落地的**工业级工程总纲**。

## 🎯 1. 项目愿景与设计哲学

OpenLex v3.2 是一个**概念驱动 (Concept-Driven)**、**游戏化就绪 (Game-Ready)**、**多语言强关联 (Polyglot-Linked)** 的现代词汇与语法图谱引擎。

**核心设计哲学：**

* **Local-First 数据锻造 (落袋为安)**：拒绝在爬取时做易碎的清洗。采用 **ELT** 流水线，以极度宽容的姿态吞吐海量异构词典（MongoDB），再以极其严苛的规则洗出高质量图谱。
* **PG 漏斗原则 (The Funnel)**：MongoDB 容纳万物（脏数据与长尾），但 PostgreSQL 绝不是垃圾桶。PG 仅保留成功挂载到核心概念上的学习词汇与精选例句。
* **Edge-First 边缘计算 (服务端决战)**：彻底拥抱现代后端架构。依托 **Rust + WebAssembly (WASI)** 配合 **Deno**，构建高性能、无状态的纯后端出题引擎。

---

## 🏗️ 2. 核心系统架构：三大柱石 (The 3 Pillars)

### 🏛️ 柱石 I: Concepticon 概念骨干与物理图谱

**定位**：系统绝对真理的源头。采用“词义分离”与“语法抽象”的极致物理建模。

* **跨语言概念锚定**：以 Concepticon 为核心（约 3000 个概念）。所有跨语言翻译均降维为“N 种语言到概念集的映射”。主键格式严格为 `"CICON_{id}"`。
* **物理词形与语义隔离**：`words` 表仅作为物理词形容器（管理长什么样、怎么发音）；一词多义必须通过 `word_senses` 表挂载到不同的 `concept_id` 上裂变。
* **DSL 语法引擎**：摒弃硬编码语法，将各语言 200-300 条语法规则 (`grammar_skills`) 抽象为 JSON 格式的 `condition_dsl` 和 `action_dsl`，供下游无状态解析。
* **语境精确锚定**：例句与单词的关联必须包含字符级的 `span_start` 和 `span_end`，为游戏引擎的高亮和点击交互提供像素级支持。

### 🏭 柱石 II: Data Forge (ELT 数据锻造厂)

**定位**：将混乱的开源数据转化为关系型数仓的重型 Python 自动化流水线。

* **敏捷单语种冲刺**：严禁全语种漫灌。由 `languages.yaml` 配置文件动态控制 Dagster 资产的拉起，跑通一门语言（如英语）的全链路后再开启下一门。
* **语言编码归一化**：在 Extract 阶段，必须通过 `langcode_turner` 将所有数据源的语言缩写强制归一化为标准 **ISO 639-3** 格式。
* **绝对的断点续传 (Idempotency)**：
* 文件级：大体积离线词典（如 Kaikki JSONL）下载具备状态感知，已存在即跳过。
* 入湖级：依靠文件 Hash 判断，已灌入 Mongo 的数据块绝不重复 I/O。


* **死信队列 (DLQ) 与人工解耦**：
* **DLQ (`unresolved_alignments`)**：清洗失败或对齐置信度低的数据无情踢入 DLQ，主流水线永不阻断。
* **手动补丁 (`manual_overrides`)**：支持人工通过可视化面板修改发音或错别字。补丁数据独立存储，在终态生成时通过 `LEFT JOIN` 覆盖，避免被流水线重跑抹除。



### 🚀 柱石 III: Engine Core (Rust WASI 游戏服务端)

**定位**：部署在服务器端（Deno Deploy / Docker），为全球客户端提供极速出题与校验 API。

* **WASI 原生 I/O 模型**：将 Rust 编译为 `wasm32-wasi`。在 Deno 服务端极速直读导出的只读 SQLite 词库。
* **无状态引擎与状态外部化**：引擎侧出题逻辑为纯函数；高频出题历史与长效 SRS（间隔重复）进度交由 **Deno KV** 维护。
* **零宕机热重载 (Hot Reload)**：数据产出新版 SQLite DB（携带 `version_id`）后，下游游戏或服务端利用热更新无缝切换实例。

---

## 🛡️ 3. 数据质量保障矩阵 (Data Quality SLA)

在 Dagster 导出最终 SQLite 之前，必须 100% 绿灯通过以下 Asset Checks（资产校验）：

| 维度 | SLA 黄金指标 (Dagster Asset Checks) | 阈值底线 | 失败策略 |
| --- | --- | --- | --- |
| **完整度** | **核心概念覆盖率**：A1-B1 核心词汇在当前 Target 语言中拥有 `word_senses`。 | `>= 98%` | 阻塞发布 (Block) |
| **富化度** | **语境密度**：进入题库的单词关联的 `example_sentences` 数量。 | `>= 1.5` 句/词 | 警告 (Warn) |
| **健壮性** | **断点续传校验**：Mongo 增量更新 Hash 不冲突。 | `100%` | 阻塞发布 (Block) |
| **健康度** | **DLQ 积压容忍度**：当前语言 `unresolved_alignments` 新增量。 | `< 10%` 总词汇 | 警告 (Warn) |

---

## 🗃️ 4. 数据源生态矩阵

通过 `forge_config.yaml` 配置，由 `core_config.py` 的 Pydantic 模型强校验。

| 数据源 | 语言覆蓋 | 内容类型 | 接入状态 |
| --- | --- | --- | --- |
| **Concepticon** | 核心 | 绝对真理图谱 (~3000 概念骨架) | ✅ 柱石基建 |
| **Kaikki** | 50+ 语言 | 词典本体（词形/IPA/释义/词性） | 🏃 进行中 |
| **Tatoeba** | 300+ 语言 | 带 Span 对齐的自然例句 | 🏃 进行中 |
| **Wiktionary** | 多语言 | 特定语法的变位表补充 | 🔜 规划中 |

---

## 🛠️ 5. 全局技术栈清单

| 领域 | 核心技术 | 职责说明 |
| --- | --- | --- |
| **Monorepo / 依赖** | `uv` Workspace | 极速管理 Python 多包依赖与共享基建层 |
| **任务编排** | Dagster | 可视化 SDA 资产调度网络与断点续传管控 |
| **数据入湖 (Lake)** | MongoDB | 容纳百川，无视嵌套深度的非结构化缓冲池 |
| **清洗与对齐** | Pydantic v2.0, `langcode_turner` | 严苛的数据结构门神与语言代码归一化 |
| **数仓与终极介质** | PostgreSQL -> SQLite | PG 执行漏斗过滤，导出极速只读的 SQLite |
| **可视化审计** | Streamlit | 统计转化漏斗，生成手动补丁 (`manual_overrides`) |
| **玩家状态基建** | **Deno KV** | 维护高并发防重出题历史与游戏进度 |
| **核心算法引擎** | **Rust (`rusqlite`)** | 内存安全的出题机与 DSL 语法解析器 |

---

## 📁 6. Monorepo 工程目录拓扑

利用 `uv` 的 Workspace 特性彻底消除定义脱节的隐患。

```text
openlex-v3-monorepo/
├── 📄 pyproject.toml               # uv Workspace 配置
├── 📄 README.md                    # 本架构大纲
├── 📄 languages.yaml               # 🌐 敏捷冲刺控制阀 (单语言发布配置)
├── 📁 design/                      # DBML v3.2 与 Schema 文档
│
├── 📁 openlex_core/                # 🧱 共享基建层
│   ├── src/
│   │   ├── models_pg.py            # SQLAlchemy 模型 (严格映射 DBML)
│   │   └── models_pydantic.py      # Pydantic v2 清洗校验契约
│
├── 📁 data_forge/                  # 🏭 柱石 II: ELT 流水线
│   ├── src/
│   │   ├── extractors/             # 带断点续传的下载器 (Kaikki/Tatoeba)
│   │   ├── pipeline/               # Dagster SDA 资产网络 & SLA Checks
│   │   └── exporters/              # PG -> SQLite 打包封卷 (挂载手动补丁)
│
├── 📁 audit_dashboard/             # 📊 可视化审计系统
│   └── app.py                      # Streamlit 看板 (数据血缘追踪与生成 Patch)
│
└── 📁 engine_core/                 # 🚀 柱石 III: 服务端 Wasm 引擎 (Rust + Deno)
    ├── Cargo.toml                  # target = "wasm32-wasi"
    └── server_deno/                # Deno KV 状态管理与 Wasm 宿主

```

---

## ⚠️ 7. 技术风险预警 (The Danger Zone)

在全面铺开业务代码前，必须优先攻克以下 P0 级风险：

1. **Risk 1: 交叉编译深水区 (`rusqlite` -> `wasm32-wasi`)**
`rusqlite` 底层依赖 C 语言。将其与 SQLite 的 FTS5 全文检索编译为 WASI 目标存在极高的工具链配置门槛。若验证失败，需考虑在 Deno 侧完成 I/O，将 Rust 纯化为仅作 CPU 密集计算的无状态出题算法。
2. **Risk 2: DLQ 唯一约束与数据血缘**
如果同一概念从数据源抓取到多条残缺不达标的数据，DLQ (`unresolved_alignments`) 极易触发主键冲突。必须确保 DLQ 的约束足够宽容，且记录精确的 `source_reference`，否则人工审计将无从下手修复。

---

