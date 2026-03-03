# tests/conftest.py
"""
pytest 全局配置：
  - 导出 respx_mock fixture（httpx 打桩，用于 SPARQL 发现测试）
"""
import pytest
import respx


@pytest.fixture
def respx_mock():
    """每个测试独立的 httpx 拦截上下文。"""
    with respx.mock(assert_all_called=False) as mock:
        yield mock
