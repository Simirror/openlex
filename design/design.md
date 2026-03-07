💡 **千锤百炼，这就是 OpenLex v3.1 的终极形态。** 经过我们在业务逻辑、边缘计算、数据治理和底层编译原理上的极限拉扯，这份文档已经褪去了所有“想当然”的学术理想，成为了一份真正可以直接指导几万行代码落地的**工业级工程总纲（The Master Blueprint）**。

请将以下内容完整复制，作为你 Monorepo 根目录下的 `README.md` 或 `ARCHITECTURE.md`。它是整个团队的最高宪法。

---

# 🌌 OpenLex v3.1 终极架构与工程大纲 (The Master Blueprint)

## 🎯 1. 项目愿景与设计哲学

OpenLex v3.1 是一个**概念驱动 (Concept-Driven)**、**游戏化就绪 (Game-Ready)**、**多语言强关联 (Polyglot-Linked)** 的现代词汇与语法图谱引擎。

**核心设计哲学：**

* **Local-First 数据锻造 (落袋为安)**：拒绝在爬取时做易碎的清洗。采用 **ELT (提取、加载、转换)** 数据湖流水线，以极度宽容的姿态吞吐海量异构词典（MongoDB），再以极其严苛的规则（Pydantic + 强枚举 Postgres）洗出高质量图谱。
* **Edge-First 边缘计算 (服务端决战)**：彻底拥抱现代后端架构。依托 **Rust + WebAssembly (WASI)** 配合 **Deno**，构建高性能、无状态的纯后端出题引擎，彻底解决版权保护与海量并发出题问题。

---

## 🏗️ 2. 核心系统架构：三大柱石 (The 3 Pillars)

### 🏛️ 柱石 I: Concepticon 概念层 (The Concept Backbone)

**定位**：系统绝对真理的源头，以 **Concepticon** 学术图谱作为所有跨语言概念的权威锚点，管理约 3000 个无语言属性的核心概念。

**数据来源 (Static Authority)**：

* **概念骨架**：`concepticon-data/concepticondata/concepticon.tsv` — 提供 `ID`（数字主键）、`GLOSS`（英文概念名）、`SEMANTICFIELD`（语义域）、`DEFINITION`（释义）、`ONTOLOGICAL_CATEGORY`（本体类型：Person/Thing / Action/Process / Property）。
* **语言映射基础层**：`concepticon-data/mappings/map-{iso}.tsv` — 格式为 `ID | CONCEPT_GLOSS///word_form | PRIORITY`，提供 40 种语言的草稿级词形对齐（覆蓋率不完整，需 Kaikki 补全）。

**工程处理原则**：

* **主键沿用 Concepticon ID**：使用原始整数 ID（如 `2`、`27`），在数据库中以字符串 `"CICON_2"` 存储，既保留溯源能力又满足主键格式校验。
* **映射层分级信任**：`map-*.tsv` 中的 `PRIORITY` 字段直接映射为 `confidence_score`（归一化处理），越高表示越受词典权威认可。
* **Kaikki 扩充**：对覆蓋率不足的语言，通过 Meilisearch 模糊对齐 Kaikki 词条来补全 `concept_word_links`，补全结果 `aligned_by = 'meilisearch_bot'`（置信度 < 1.0）。

### 🏭 柱石 II: Data Forge (ELT 数据锻造厂)

**定位**：将混乱的开源数据转化为关系型数仓的重型 Python 流水线。

* **调度引擎 (Dagster)**：全面采用 **SDA (Software-Defined Assets)** 资产驱动模型。自带血缘监控 UI、断点续跑与幂等性保证。
* **数据流转机制 (The ELT Bridge)**：
1. **Extract & Load (提取与入湖)**：下载数十 GB 离线词典（Kaikki, OMW），原封不动灌入 **MongoDB (Data Lake)**。
2. **Transform (清洗与转换)**：Python 插件抽取数据，通过 **Pydantic** 严格校验关卡。
3. **Semantic Alignment (语义对齐)**：遇到无 Q-Node 的单语言词汇，呼叫作为短暂服务 (Ephemeral Service) 的 **Meilisearch** 进行跨语言模糊对齐。
4. **Staging (聚合入仓)**：清洗合格的数据存入 **PostgreSQL (Data Warehouse)**，受 DBML 级别联合唯一约束和强枚举保护。


* **死信队列 (DLQ - Dead Letter Queue)**：校验失败或对齐得分 `< 0.6` 的脏数据，会被无情踢入 `unresolved_alignments` 表。主流水线永不阻断。
* **终极产物**：打包导出单文件只读 **SQLite (`openlex_v3_{version}.db`)**，并注入包含构建哈希的 `_openlex_metadata`。

### 🚀 柱石 III: Engine Core (Rust WASI 游戏服务端)

**定位**：部署在服务器端（Deno Deploy / Docker），为全球客户端提供极速出题与校验 API。

* **WASI 原生 I/O 模型**：将 Rust 编译为 `wasm32-wasi`。在 Deno 服务端获得原生级别的文件系统读写能力，极速直读数十 MB 的 SQLite 词库。
* **无状态引擎与状态外部化**：
* **引擎侧**：出题逻辑（如 `generateClozeTest`）为纯函数，由调用方传入 `exclude_word_ids` 以防止重复出题。
* **状态侧**：引入 **Deno KV** 维护高频出题历史与长效 SRS（间隔重复）进度。


* **零宕机热重载 (Hot Reload)**：数据产出新版 SQLite DB 后，服务端利用 Symlink (软链接) 或蓝绿部署切换实例，玩家全程零感知。
* **Component Model 跨语言互操作**：摒弃传统 JS 胶水代码，采用 W3C 标准的 **WIT (Wasm Interface Type)** 与 `wit-bindgen`，在 Deno 端生成绝对纯净、类型安全的 TypeScript 接口。

---

## 🛡️ 3. 数据质量保障矩阵 (Data Quality SLA)

在 Dagster 导出最终 SQLite 之前，必须 100% 绿灯通过以下 Asset Checks（资产校验），否则熔断发布流程：

| 维度 | SLA 黄金指标 (Dagster Asset Checks) | 阈值底线 | 失败策略 |
| --- | --- | --- | --- |
| **完整度** | **核心概念覆盖率**：A1-B1 核心词汇在主要语言中拥有 `word_senses`。 | `>= 98%` | 阻塞发布 (Block) |
| **富化度** | **多媒体覆盖率**：解析的 `words` 拥有 IPA 音标或发音 URL。 | `>= 85%` | 警告 (Warn) |
| **富化度** | **语境密度**：进入题库的单词关联的 `example_sentences` 数量。 | `>= 1.5` 句/词 | 警告 (Warn) |
| **可靠度** | **图谱高置信度**：`universal_relations` 中 `confidence_score >= 0.8` 的占比。 | `>= 90%` | 阻塞发布 (Block) |
| **可靠度** | **词法拆解合格率**：可合规拆解为 `word_components` 的派生词比例。 | `>= 75%` | 警告 (Warn) |
| **健康度** | **DLQ 积压容忍度**：`unresolved_alignments` 死信队列的绝对行数上限。 | `< 1000` 行 | 阻塞发布 (Block) |

---

## 🗃️ 4. 数据源生态矩阵 (Data Source Ecosystem)

数据源按**服务模式**分为三类，对应 `forge_config.yaml` 中的三级 `plugins` 配置节，由 `core_config.py` 的强类型 Pydantic 模型分别校验。

### 🌐 类型 A：通用数据源 (Universal Multi-language)

支持配置多目标语言（`target_languages`），同一套插件代码服务全语言。`forge_config.yaml` 中的 `plugins.universal` 节。

| 数据源 | 语言覆蓋 | 内容类型 | 接入状态 |
| --- | --- | --- | --- |
| **Kaikki** | 50+ 语言 | 词典（词形/IPA/释义/词性） | ✅ 已实现 |
| **Tatoeba** | 300+ 语言 | 带 Span 对齐的自然例句 | ✅ 已实现 |
| **Concepticon mappings** | 40 种语言 | 概念→词形草稿映射（优先度加权）| ✅ 已实现 |
| ConceptNet | 30+ 语言 | 跨语言实体关系图谱 | 🔜 规划中 |

### 🎯 类型 B：单语言专用数据源 (Single-language Specialized)

硬编码目标语言，提供该语言的深度权威数据（无 `target_languages` 配置）。`forge_config.yaml` 中的 `plugins.single_lang` 节。

| 数据源 | 语言 | 内容类型 | 接入状态 |
| --- | --- | --- | --- |
| **Sõnaveeb** | 爱沙尼亚语 (et) | 国家权威词典 + 词形变化表 | 🔜 规划中 |
| **DWDS** | 德语 (de) | 权威词频统计与历史语料 | 🔜 规划中 |
| **JMdict / JMdictDB** | 日语 (ja) | 结构化词典含词形变化注释 | 🔜 规划中 |
| **CC-CEDICT** | 中文 (zh) | 中英双语词典 | 🔜 规划中 |
| **OpenRussian** | 俄语 (ru) | 开源俄语词形变化词典 | 🔜 规划中 |

### 🔧 类型 C：辅助/元数据数据源 (Auxiliary)

不提供词汇本体，而是对已有词汇进行**富化**（频率、难度分级、音频、实体元数据）。`forge_config.yaml` 中的 `plugins.auxiliary` 节。

| 数据源 | 内容类型 | 输出字段 | 接入状态 |
| --- | --- | --- | --- |
| **SUBTLEX** | 真实字幕语料词频排序 | `words.frequency_rank` | 🔜 规划中 |
| **CEFR 词表** | 欧洲语言框架难度分级 | `words.cefr_level` | 🔜 规划中 |
| **Wikidata** | 实体元数据（emoji、图片链接）| `master_concepts.emoji` | 🔜 规划中 |
| **Common Voice / Forvo** | 真人朗读发音音频 | `words.audio_url` | 🔜 规划中 |

---

## 🛠️ 5. 全局技术栈清单 (Tech Stack)

| 领域 | 核心技术 | 职责说明 |
| --- | --- | --- |
| **Monorepo 管理** | `uv` Workspace | 极速管理 Python 多包依赖与共享基建层 |
| **任务编排** | Dagster, Typer | 可视化 SDA 资产调度网络与传感器监控 |
| **数据入湖 (Data Lake)** | MongoDB | 容纳百川，无视嵌套深度的非结构化缓冲池 |
| **清洗与对齐** | Pydantic 2.0, Meilisearch | 严苛的数据结构门神与跨语言模糊搜索引擎 |
| **数仓与终极介质** | PostgreSQL -> SQLite | PG 承载业务校验，导出极速只读的 SQLite 发布盘 |
| **玩家状态基建** | **Deno KV** | 维护高并发防重出题历史与长效游戏进度 |
| **核心算法引擎** | **Rust (`rusqlite`)** | 内存安全的出题机与图谱分析器 |
| **服务端运行宿主** | **Deno (TypeScript) + WASI** | 高并发服务端网关，通过 `wit-bindgen` 桥接 Wasm |

---

## 📁 6. Monorepo 工程目录拓扑 (The Workspace)

利用 `uv` 的 Workspace 特性，将底层数据模型抽取为 `openlex_core` 共享基建，彻底消除定义脱节的隐患。

```text
openlex-v3-monorepo/
├── 📄 pyproject.toml               # uv Workspace (members = ["openlex_core", "data_forge"])
├── 📄 README.md                    # 本架构大纲
├── 📁 design/                      # 宪法存放地 (DBML + 架构文档)
│
├── 📁 concepticon-data/            # 🏛️ 柱石 I: Concepticon 学术图谱 (Git Submodule)
│   ├── concepticondata/
│   │   └── concepticon.tsv         # 权威概念骨架 (~3000 条，含语义域与本体类型)
│   └── mappings/
│       └── map-{iso}.tsv           # 40 种语言的草稿级词形映射 (优先度加权)
│
├── 📁 openlex_core/                # 🧱 共享基建层 (被 data_forge 依赖)
│   ├── pyproject.toml
│   └── src/
│       ├── db_session.py           # PG 连接池与会话工厂
│       ├── models_pg.py            # SQLAlchemy 模型 (包含全套 CheckConstraint 与 Enum)
│       └── models_pydantic.py      # 数据清洗与 DLQ 契约定义
│
├── 📁 data_forge/                  # 🏭 柱石 II: ELT 流水线
│   ├── pyproject.toml
│   └── src/
│       ├── plugins/
│       │   ├── concepts/           # Concepticon 概念层插件 (解析 .tsv + mappings)
│       │   ├── kaikki/             # Kaikki 词典插件 (Extract + Transform)
│       │   └── tatoeba/            # Tatoeba 例句插件 (Extract + Transform)
│       ├── pipeline/               
│       │   ├── assets.py           # Dagster SDA 资产网络
│       │   ├── checks.py           # 落地 SLA 指标的断言
│       │   └── sensors.py          # 轮询 DLQ 的事件触发器
│       └── exporters/              # PG -> SQLite 打包封卷脚本
│
├── 📁 engine_core/                 # 🚀 柱石 III: 服务端 Wasm 引擎
│   ├── Cargo.toml                  # target = "wasm32-wasi"
│   ├── wit/                        
│   │   └── openlex.wit             # WASI 接口定义 (出题函数的签名)
│   └── src/
│       ├── db.rs                   # WASI 兼容的 SQLite 直读层
│       ├── games/                  # 无状态出题算法
│       └── lib.rs                  # wit-bindgen 接口实现
│
└── 📁 server_deno/                 # 🌐 游戏边缘服务器后端 (TypeScript)
    ├── deno.json                   
    └── src/
        ├── main.ts                 # Deno HTTP/WebSocket 接口路由
        ├── wasi_loader.ts          # 初始化 WASI 上下文并挂载 SQLite
        └── state_manager.ts        # 连接 Deno KV，注入玩家历史状态去重

```

---

## ⚠️ 7. 技术风险与 PoC 里程碑 (Risks & Proof of Concepts)

本架构引入了极其前沿的端云技术栈，在全面铺开业务代码前，必须优先攻克以下两大 **P0 级**技术验证（PoC）：

* **Risk 1: 交叉编译可行性 (`rusqlite` -> `wasm32-wasi` + FTS5)**
* **描述**：`rusqlite` 依赖 C FFI。将其与 SQLite 的全文检索 (FTS5) 扩展一并编译为 WASI 目标存在极高的工具链配置门槛（强依赖 `wasi-sdk` 或 `zig cc`）。
* **PoC 目标**：成功构建一个极简 Rust 模块，打包包含 FTS5 的 SQLite C 源码，输出 `.wasm`，并在 Deno 中成功执行 `MATCH` 查询。


* **Risk 2: WASI Component Model 在 Deno 中的生产稳定性**
* **描述**：Deno 对 WASI Preview 2 和 `wit-bindgen` 的底层文件系统映射 API 仍处于活跃迭代期，可能存在行为不一致。
* **降级预案**：若 Component Model I/O 验证失败，立即降级为传统 `wasm32-wasi` 配合手写 FFI 内存指针传递；若 Wasm 文件沙盒彻底受限，则终极降级为 Deno FFI 直接调用原生 Rust 动态库 (`.so`/`.dylib`)。



---

