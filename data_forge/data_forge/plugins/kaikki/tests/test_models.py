import pytest
from data_forge.plugins.kaikki.models_pydantic import KaikkiWordRecord

def test_kaikki_pydantic_parsing_success():
    """测试标准清洗逻辑：核心字段提取、词性映射、IPA选择与废字段丢弃"""
    raw_dirty_json = {
        "word": "apple",
        "pos": "noun", # 小写词性
        "lang": "English",
        "lang_code": "en",
        "senses": [
            {"glosses": ["A fruit."], "tags": ["countable"]}
        ],
        "sounds": [
            {"ipa": "/ˈæp.əl/", "tags": ["UK", "Received-Pronunciation"]},
            {"audio": "apple.ogg"} # 没有 IPA 的杂音数据
        ],
        "random_junk_field": "This should be ignored by extra='ignore'"
    }
    
    record = KaikkiWordRecord(**raw_dirty_json)
    
    # 1. 验证词性自动映射到 DBML 强枚举
    assert record.pos == "NOUN" 
    
    # 2. 验证业务方法：正确挑出带 UK 标签的 IPA
    assert record.get_best_ipa() == "/ˈæp.əl/"
    
    # 3. 验证嵌套结构解析
    assert len(record.senses) == 1
    assert record.senses[0].glosses[0] == "A fruit."
    
    # 4. 验证宽进严出：脏字段被剥离
    assert not hasattr(record, "random_junk_field")

def test_kaikki_pydantic_fallback_pos():
    """测试未知的词性是否能被安全降级为 'X' (Other)"""
    raw_json = {"word": "wtf", "pos": "weird_pos", "lang": "English", "lang_code": "en"}
    record = KaikkiWordRecord(**raw_json)
    assert record.pos == "X"

def test_kaikki_pydantic_missing_required():
    """测试缺失必填字段时必须抛出 ValueError，触发死信队列机制"""
    raw_json = {"pos": "noun"} # 缺失 'word', 'lang' 等
    with pytest.raises(ValueError):
        KaikkiWordRecord(**raw_json)