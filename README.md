# 🌌 OpenLex v3.1

**概念驱动 · 游戏化就绪 · 多语言强关联** 的现代词汇图谱引擎。

OpenLex 以 [Concepticon](https://concepticon.clld.org/) 学术图谱作为跨语言概念锚点，汇聚 Kaikki（机器可读 Wiktionary）与 Tatoeba 例句库，通过 Dagster ELT 流水线锻造成结构化的多语言词汇图谱，最终打包为单文件只读 SQLite 供 Rust/WASM 游戏引擎直接读取。

> 完整架构文档见 [design/design.md](design/design.md)。

---

## 🏗️ 三大柱石架构

```
┌─────────────────────────────────────────────────────────────┐
│  柱石 I: Concepticon 概念层                                   │
│  ~4074 个无语言属性的核心概念 (CICON_* 主键)                   │
│  + 40 种语言的草稿词形映射 (map-{iso}.tsv)                    │
└─────────────────────┬───────────────────────────────────────┘
                      │ Phase A/B/C/D
┌─────────────────────▼───────────────────────────────────────┐
│  柱石 II: Data Forge (ELT 流水线)                             │
│  Kaikki → MongoDB (数据湖) → PostgreSQL (数仓)               │
│  Tatoeba → 例句与 Span 对齐                                   │
│  Meilisearch → Phase D 模糊补全未对齐概念                     │
│  最终导出 → openlex_v3_{version}.db (SQLite)                  │
└─────────────────────┬───────────────────────────────────────┘
                      │
┌─────────────────────▼───────────────────────────────────────┐
│  柱石 III: Engine Core (Rust WASM + Deno 服务端)              │
│  wasm32-wasi 出题引擎 + Deno KV 玩家状态 + WIT 接口           │
└─────────────────────────────────────────────────────────────┘
```

---

## 📦 Monorepo 结构

```
openlex/
├── pyproject.toml              # uv Workspace (members = [openlex_core, data_forge])
├── docker-compose.yml          # 一键启动 PostgreSQL + MongoDB + Meilisearch
├── design/                     # 架构文档与 DBML Schema
│   ├── design.md               # 工程总纲 (Master Blueprint)
│   ├── schema_openlex_sdk_v3.2.dbml
│   └── master_concept_forge.dbml
├── concepticon-data/           # Git Submodule — Concepticon 学术图谱
│   ├── concepticondata/
│   │   ├── concepticon.tsv     # 概念骨架 (~4074 条)
│   │   └── conceptlists/
│   └── mappings/
│       └── map-{iso}.tsv       # 40 种语言草稿映射
├── openlex_core/               # 共享基建层 (DB 连接、Pydantic 模型)
└── data_forge/                 # 柱石 II: ELT 流水线
    ├── forge_config.yaml       # 运行时配置 (数据库 URI、目标语言)
    └── data_forge/
        ├── core_config.py      # 三层插件配置 (Pydantic)
        ├── assets_init.py      # DDL: 创建 7 张 PG 表
        ├── definitions.py      # Dagster Definitions 入口
        └── plugins/
            ├── concepts/       # Concepticon 四阶段对齐流水线
            ├── kaikki/         # Kaikki 词典 Extract + Transform
            └── tatoeba/        # Tatoeba 例句 Extract + Transform
```

---

## ⚡ 快速开始

### 前置依赖

- Python ≥ 3.11，[uv](https://github.com/astral-sh/uv)
- Docker（运行数据库服务）

### 1. 克隆并初始化

```bash
git clone --recurse-submodules <repo-url>
cd openlex
uv sync
```

> 若已克隆但 `concepticon-data/` 为空，执行：
> ```bash
> git submodule update --init --recursive
> ```

### 2. 启动数据库服务

```bash
docker compose up -d
```

启动后可用服务：

| 服务 | 端口 | 用途 |
|---|---|---|
| PostgreSQL | 5432 | 关系型数仓 |
| MongoDB | 27017 | 原始数据湖 |
| Meilisearch | 7700 | 模糊概念对齐 |

### 3. 配置目标语言

编辑 `data_forge/forge_config.yaml`，在 `plugins.universal.kaikki.target_languages` 和 `tatoeba.target_languages` 中添加目标语言（ISO-639-3 代码）：

```yaml
plugins:
  universal:
    kaikki:
      target_languages:
        - est   # 爱沙尼亚语
        - deu   # 德语
```

### 4. 启动 Dagster UI 并运行流水线

```bash
cd data_forge
uv run dagster dev
```

> Dagster 新版也可使用 `uv run dg dev`。

打开 http://localhost:3000，在 Assets 视图中按以下顺序物化（Materialize）资产：

```
pg_warehouse_schema
  → kaikki_raw_files → kaikki_mongodb_collection → kaikki_pg_warehouse → kaikki_meili_word_index
  → tatoeba_raw_files → tatoeba_mongodb_collection → tatoeba_pg_warehouse
  → concepticon_master_concepts → concepticon_lang_seed
      → concepticon_kaikki_alignment → concepticon_meili_gapfill
```

---

## 🗃️ 数据源插件体系

`core_config.py` 的三层插件配置，对应 `forge_config.yaml` 的三个 `plugins` 子节：

| 类型 | 配置节 | 说明 | 当前状态 |
|---|---|---|---|
| **A 通用多语言** | `plugins.universal` | Kaikki、Tatoeba、Concepticon mappings | ✅ 已实现 |
| **B 单语言专用** | `plugins.single_lang` | DWDS、JMdict、Sõnaveeb | 🔜 规划中 |
| **C 辅助元数据** | `plugins.auxiliary` | SUBTLEX 词频、CEFR 分级、Wikidata | 🔜 规划中 |

---

## 🛠️ 核心技术栈

| 领域 | 技术 |
|---|---|
| Monorepo 管理 | `uv` Workspace |
| ELT 调度 | Dagster SDA |
| 数据湖 | MongoDB |
| 数仓 | PostgreSQL |
| 模糊对齐 | Meilisearch |
| 配置校验 | Pydantic v2 + pydantic-settings |
| ID 生成 | MurmurHash3 (`mmh3`) |
| 语言代码标准化 | `langcode-turner` |
| 游戏引擎（规划） | Rust `wasm32-wasi` + Deno |

---

## 📐 Schema 概览

PostgreSQL 数仓共 7 张核心表：

| 表名 | 说明 |
|---|---|
| `master_concepts` | Concepticon 概念骨架 (`CICON_*` 主键) |
| `concepticon_raw_mappings` | Phase B 暂存层：概念→词形草稿 |
| `concept_word_links` | 最终对齐结果（精确匹配 / 模糊匹配） |
| `unresolved_alignments` | DLQ 死信队列，待人工审核或二次补全 |
| `words` | 来自 Kaikki 的全量词汇（MurmurHash ID） |
| `example_sentences` | Tatoeba 例句 |
| `sentence_word_links` | 例句↔词汇 Span 对齐桥接表 |

完整 Schema 见 [design/schema_openlex_sdk_v3.2.dbml](design/schema_openlex_sdk_v3.2.dbml)。

---

## 📄 许可证

本项目仅用于学术与个人研究目的。所引用的外部数据集（Concepticon、Kaikki、Tatoeba）各自遵从其原始许可证。
