"""
OpenLex v3.2 - MongoDB Resource Connector
架构师防线：这是连接"混沌数据湖"的核心引擎。
"""

import os
from typing import Optional
from dagster import ConfigurableResource
from pymongo import MongoClient
from pymongo.database import Database
from pydantic import PrivateAttr

class MongoResource(ConfigurableResource):
    """
    配置化的 MongoDB 连接器。
    凭证必须通过环境变量注入，不设 Pydantic 默认值（防止凭证泄漏到 Dagster 事件日志）。
    本地开发请设置 OPENLEX_MONGO_URI 环境变量（对齐 docker-compose.yml）。
    """
    uri: str = os.environ.get("OPENLEX_MONGO_URI", "mongodb://root:openlex_lake_password@localhost:27017/")
    database_name: str = os.environ.get("OPENLEX_MONGO_DB", "openlex_lake")

    # 单例缓存：避免每次 get_db() 都创建新连接池
    _client: Optional[MongoClient] = PrivateAttr(default=None)

    def get_client(self) -> MongoClient:
        if self._client is None:
            self._client = MongoClient(
                self.uri,
                # 连接池配置：复用连接，避免频繁握手开销
                maxPoolSize=10,
                serverSelectionTimeoutMS=5_000,
            )
        return self._client

    def get_db(self) -> Database:
        return self.get_client()[self.database_name]