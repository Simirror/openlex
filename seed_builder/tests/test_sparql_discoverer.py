# tests/test_sparql_discoverer.py
"""
sparql_discoverer 的单元测试：
  - generate_number_qnodes 验证离线输出数量与格式
  - discover_qnodes_for_bucket 对 httpx 打桩（mock），不真实调 Wikidata
"""
import pytest
import pytest_asyncio

from seed_builder.sparql_discoverer import generate_number_qnodes, discover_qnodes_for_bucket


# ---------------------------------------------------------------------------
# generate_number_qnodes（完全离线，无需 mock）
# ---------------------------------------------------------------------------
class TestGenerateNumberQnodes:
    @pytest.mark.asyncio
    async def test_returns_list(self):
        ids = await generate_number_qnodes()
        assert isinstance(ids, list)

    @pytest.mark.asyncio
    async def test_contains_zero(self):
        ids = await generate_number_qnodes()
        assert "LEX_NUM_0" in ids

    @pytest.mark.asyncio
    async def test_0_to_20_complete(self):
        ids = await generate_number_qnodes()
        for n in range(0, 21):
            assert f"LEX_NUM_{n}" in ids

    @pytest.mark.asyncio
    async def test_decades_30_to_100(self):
        ids = await generate_number_qnodes()
        for n in range(30, 101, 10):
            assert f"LEX_NUM_{n}" in ids

    @pytest.mark.asyncio
    async def test_ordinals_1_to_10(self):
        ids = await generate_number_qnodes()
        for n in range(1, 13):  # 现已扩展至 12（覆盖月份语境）
            assert f"LEX_ORD_{n}" in ids

    @pytest.mark.asyncio
    async def test_large_units_present(self):
        ids = await generate_number_qnodes()
        assert "LEX_NUM_1000" in ids
        assert "LEX_NUM_1000000" in ids

    @pytest.mark.asyncio
    async def test_all_are_valid_lex_format(self):
        import re
        ids = await generate_number_qnodes()
        pattern = re.compile(r'^LEX_[A-Z0-9_]+$')
        for lex_id in ids:
            assert pattern.match(lex_id), f"格式非法: {lex_id}"

    @pytest.mark.asyncio
    async def test_total_count_is_50(self):
        """0-20(21) + 30-100/10(8) + 大数(4) + 补充(5: 200/500/HALF/QUARTER/THIRD) + 序数词1-12(12) = 50"""
        ids = await generate_number_qnodes()
        assert len(ids) == 50, f"应产出 50 个，实际 {len(ids)}"


# ---------------------------------------------------------------------------
# discover_qnodes_for_bucket（mock httpx）
# ---------------------------------------------------------------------------
class TestDiscoverQnodesForBucket:
    @pytest.mark.asyncio
    async def test_returns_qnode_list(self, respx_mock):
        """mock Wikidata SPARQL 端点，验证 Q-Node 提取逻辑。"""
        fake_body = {
            "results": {
                "bindings": [
                    {"concept": {"value": "http://www.wikidata.org/entity/Q144"}},
                    {"concept": {"value": "http://www.wikidata.org/entity/Q146"}},
                ]
            }
        }
        respx_mock.get("https://query.wikidata.org/sparql").respond(200, json=fake_body)

        result = await discover_qnodes_for_bucket(
            sparql_base="?concept wdt:P31 wd:Q729",
            quota=2,
            require_emoji=False,
        )
        assert "Q144" in result
        assert "Q146" in result

    @pytest.mark.asyncio
    async def test_empty_results_returns_empty_list(self, respx_mock):
        fake_body = {"results": {"bindings": []}}
        respx_mock.get("https://query.wikidata.org/sparql").respond(200, json=fake_body)

        result = await discover_qnodes_for_bucket(
            sparql_base="?concept wdt:P31 wd:Q_NONEXISTENT",
            quota=5,
        )
        assert result == []
