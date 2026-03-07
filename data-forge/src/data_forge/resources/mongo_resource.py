"""
OpenLex v3.2 - MongoDB Resource Connector
架构师防线：这是连接“混沌数据湖”的核心引擎。
"""

from dagster import ConfigurableResource
from pymongo import MongoClient
from pymongo.database import Database

class MongoResource(ConfigurableResource):
    """
    配置化的 MongoDB 连接器。
    默认参数已对齐项目根目录的 docker-compose.yml
    """
    uri: str = "mongodb://root:openlex_lake_password@localhost:27017/"
    database_name: str = "openlex_lake"

    def get_client(self) -> MongoClient:
        return MongoClient(self.uri)

    def get_db(self) -> Database:
        return self.get_client()[self.database_name]