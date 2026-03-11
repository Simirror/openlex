"""
OpenLex v3.2 - 统一配置入口

消除各脚本中散落的 URI 字符串，所有数据库连接信息统一从此处取得。
优先级：环境变量 > docker-compose 本地默认值。

用法：
    from openlex_core.config import PG_URI, MONGO_URI, MONGO_DB

    # SQLAlchemy
    engine = create_engine(PG_URI)

    # PyMongo
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
"""

import os

# ── PostgreSQL ────────────────────────────────────────────────────────────────
PG_URI: str = os.environ.get(
    "OPENLEX_PG_URI",
    "postgresql+psycopg2://postgres:openlex_pg_password@localhost:5432/openlex_warehouse",
)

# ── MongoDB ───────────────────────────────────────────────────────────────────
MONGO_URI: str = os.environ.get(
    "OPENLEX_MONGO_URI",
    "mongodb://root:openlex_lake_password@localhost:27017/",
)
MONGO_DB: str = os.environ.get("OPENLEX_MONGO_DB", "openlex_lake")

# ── SQLite 导出路径 ───────────────────────────────────────────────────────────
# 运行时由 export_sqlite asset 写入，此处提供 CLI 工具的默认读取路径
SQLITE_EXPORTS_DIR: str = os.environ.get(
    "OPENLEX_SQLITE_DIR",
    "",  # 留空；脚本启动时按 data-forge/exports/ 相对路径解析
)

# ── 补丁目录 ──────────────────────────────────────────────────────────────────
PATCHES_DIR: str = os.environ.get("OPENLEX_PATCHES_DIR", "")
