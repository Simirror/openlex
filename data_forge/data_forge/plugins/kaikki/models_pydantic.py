from pydantic import BaseModel, Field, field_validator, ConfigDict
from typing import List, Optional
# 1. 最底层的嵌套：例句
class KaikkiExample(BaseModel):
    text: str
    translation: Optional[str] = None
    ref: Optional[str] = None # 来源文献

# 2. 中层嵌套：释义 (Senses)
class KaikkiSense(BaseModel):
    # Kaikki 的释义很多时候包含在 glosses 数组里
    glosses: List[str] = Field(default_factory=list)
    raw_glosses: List[str] = Field(default_factory=list)
    tags: List[str] = Field(default_factory=list)
    examples: List[KaikkiExample] = Field(default_factory=list)

# 3. 中层嵌套：发音 (Sounds)
class KaikkiSound(BaseModel):
    ipa: Optional[str] = None
    audio: Optional[str] = None
    tags: List[str] = Field(default_factory=list)

# 4. 顶层结构：单条词汇记录
class KaikkiWordRecord(BaseModel):
    """
    极度宽容的顶层模型：只提取我们需要入库的字段，忽略其他几百个噪音字段。
    """
    # 🚀 Pydantic V2 终极写法：使用 model_config 替代旧的 class Config
    model_config = ConfigDict(extra='ignore')
    
    word: str
    pos: str
    lang: str
    lang_code: str
    
    senses: List[KaikkiSense] = Field(default_factory=list)
    sounds: List[KaikkiSound] = Field(default_factory=list)

    @field_validator('pos')
    @classmethod
    def map_pos_to_universal(cls, v: str) -> str:
        pos_map = {
            "noun": "NOUN", "verb": "VERB", "adj": "ADJ", "adv": "ADV",
            "pron": "PRON", "prep": "ADP", "conj": "CCONJ", "intj": "INTJ"
        }
        return pos_map.get(v.lower(), "X")
        
    def get_best_ipa(self) -> Optional[str]:
        for sound in self.sounds:
            if sound.ipa and "UK" in sound.tags:
                return sound.ipa
        for sound in self.sounds:
            if sound.ipa:
                return sound.ipa
        return None