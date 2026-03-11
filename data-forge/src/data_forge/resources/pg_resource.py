"""
OpenLex v3.2 - PostgreSQL Resource Connector
架构师防线：连接严格的关系型数仓 (The PG Funnel)。
"""

import os
from typing import Optional
from dagster import ConfigurableResource
from pydantic import PrivateAttr
from sqlalchemy import create_engine, Engine

class PostgresResource(ConfigurableResource):
    """
    配置化的 PostgreSQL 连接器。
    凭证从环境变量读取，本地开发默认对齐 docker-compose.yml。
    Engine 实例在进程生命周期内复用（连接池单例），避免频繁握手开销。
    """
    # ⚠️ 必须使用兼容 SQLAlchemy 2.0 的 URL 格式
    uri: str = os.environ.get("OPENLEX_PG_URI", "postgresql+psycopg2://postgres:openlex_pg_password@localhost:5432/openlex_warehouse")

    # 单例缓存：Engine 持有连接池，整个进程生命周期内复用
    _engine: Optional[Engine] = PrivateAttr(default=None)

    def get_engine(self) -> Engine:
        """返回缓存的 SQLAlchemy Engine（连接池复用）。"""
        if self._engine is None:
            self._engine = create_engine(
                self.uri,
                pool_pre_ping=True,   # 防止空闲连接超时断开
                pool_size=5,
                max_overflow=10,
            )
        return self._engine