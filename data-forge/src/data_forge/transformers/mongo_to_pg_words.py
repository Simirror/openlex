"""
OpenLex v3.2 - Mongo to PG Funnel (The Great Purge v2 - Full Extraction)
架构师防线：榨干 Kaikki JSON 的每一滴价值 (发音、释义、例句)，并维持极速的 PG 原生批量写入。
"""

from sqlalchemy.orm import Session
from sqlalchemy.dialects.postgresql import insert as pg_insert
from dagster import asset, AssetExecutionContext, MaterializeResult, MetadataValue

from data_forge.pipeline.config_loader import load_active_sprint_languages
from data_forge.resources.mongo_resource import MongoResource
from data_forge.resources.pg_resource import PostgresResource
import hashlib
from openlex_core.models_pg import (
    Concept, Word, WordSense, ConceptDefinition, ExampleSentence, 
    SentenceWordLink, UnresolvedAlignment, ConcepticonRawMapping
)
from openlex_core.models_pydantic import (
    WordSchema, WordSenseSchema, ConceptDefinitionSchema, 
    ExampleSentenceSchema, SentenceWordLinkSchema, UnresolvedAlignmentSchema
)
from pydantic import ValidationError

# 购入官方映射解析工具，供空映射时内联展开刘用
from data_forge.transformers.concepticon_mapping_seeder import (
    _build_iso3_to_file_map, _parse_mapping_file
)

# 需要用 zh_pron 字段提取发音的中文系语言
_ZHO_LANG_IDS = {"zho", "cmn", "yue", "wuu"}

# 简繁转换器：模块加载时初始化一次，避免每条词重建
try:
    import opencc as _opencc
    _T2S = _opencc.OpenCC('t2s')  # 繁体 → 简体
except ImportError:
    _T2S = None


def _to_simplified(text: str | None) -> str | None:
    """Convert traditional Chinese to simplified. No-op for None or non-Chinese."""
    if text and _T2S:
        return _T2S.convert(text)
    return text


def _extract_sounds(sounds: list, lang_id: str) -> tuple[str | None, str | None, str | None]:
    """
    从 Kaikki sounds 数组萃取 (ipa, romanization, audio_url)。

    中文系 (zho 等): sounds 同时存在 zh_pron 和 ipa 字段
      ipa          = 汉语国际音标 (Sinological-IPA + Standard-Chinese)，如 /pʰiŋ³⁵ ku̯ɔ²¹⁴/
      romanization = 普通话拼音 (Standard-Chinese + Pinyin)，如 píngguǒ
    其他语言: 直接提取 ipa 字段。
    audio_url: 优先 mp3_url > ogg_url，规避仅包含文件名的 audio 字段。
    """
    ipa_val: str | None = None
    romanization_val: str | None = None
    audio_url: str | None = None

    is_chinese = lang_id in _ZHO_LANG_IDS

    for s in sounds:
        # 音频 URL：优先完整 mp3，其次 ogg；audio 字段只是文件名，不是 URL
        if "audio" in s and audio_url is None:
            audio_url = s.get("mp3_url") or s.get("ogg_url")

        tags = set(s.get("tags", []))

        if is_chinese:
            # 宽式音标 (IPA)：取 Standard-Chinese 的 Sinological-IPA
            if ipa_val is None and "ipa" in s and "Standard-Chinese" in tags and "Sinological-IPA" in tags:
                ipa_val = s["ipa"]
            # 拼音 (romanization)：取 Standard-Chinese 的 Pinyin（首个小写字母开头的自然语音，排除大写的文言形式）
            if romanization_val is None and "zh_pron" in s and "Pinyin" in tags and "Standard-Chinese" in tags:
                zh_pron = s["zh_pron"]
                if zh_pron and zh_pron[0].islower():
                    romanization_val = zh_pron
        else:
            if ipa_val is None and "ipa" in s:
                ipa_val = s.get("ipa")

    return ipa_val, romanization_val, audio_url


def gen_id(*args) -> int:
    """
    🚀 架构师防线：使用 MD5 生成跨进程、跨机器绝对稳定的 i64 唯一主键。
    彻底抛弃带有随机盐的内置 hash()。
    """
    s = "_".join(map(str, args)).encode('utf-8')
    return int(hashlib.md5(s).hexdigest()[:15], 16) & ((1 << 63) - 1)

def flush_batches(session: Session, batches: dict):
    """动态并发冲刷：按正确的依赖顺序写入所有表"""
    write_order = [
        (Word, 'words', ['lang_id', 'lemma', 'pos']), 
        (WordSense, 'senses', ['word_id', 'concept_id']), 
        (ConceptDefinition, 'defs', ['id']),
        (ExampleSentence, 'sentences', ['id']),
        (SentenceWordLink, 'links', ['sentence_id', 'word_id', 'span_start']),
        (UnresolvedAlignment, 'dlq', ['concept_id', 'lang_id', 'failed_word_form'])
    ]
    
    for ModelClass, batch_key, index_elements in write_order:
        data_list = batches.get(batch_key, [])
        if data_list:
            stmt = pg_insert(ModelClass).values(data_list).on_conflict_do_nothing(index_elements=index_elements)
            session.execute(stmt)
            data_list.clear() 
    
    session.commit()

# ==========================================
# 🚀 架构师核心变更：多语言动态雷达
# ==========================================
_ISO3_TO_MAPPING_FILE = _build_iso3_to_file_map()  # 模块加载时扫描一次，缓存备用


def load_language_concept_map(session: Session, lang_id: str, context=None) -> dict:
    """
    加载当前冲刺语言的 Word Form -> Concept ID 映射。
    优先从 DB 读取（已由 seed_concepticon_mappings_to_pg 写入）。
    若 DB 操中该语言空表，自动从官方 mapping TSV 内联展开刘用（自愈备用）。
    使用 asc() 排序，确保字典中后写入的高 Priority 覆盖低 Priority。
    """
    mappings = session.query(ConcepticonRawMapping).filter(
        ConcepticonRawMapping.lang_id == lang_id
    ).order_by(ConcepticonRawMapping.priority.asc()).all()

    if mappings:
        return {m.word_form.lower(): m.concept_id for m in mappings}

    # 内联展开刘用：DB 中该语言尚未播种，直接从 TSV 文件临时加载
    tsv_path = _ISO3_TO_MAPPING_FILE.get(lang_id)
    if tsv_path:
        if context:
            context.log.warning(
                f"⚠️ [{lang_id.upper()}] DB 中无概念映射，正在从官方 TSV 内联加载 ({tsv_path.name})。"
                f"建议先执行 seed_concepticon_mappings_to_pg 资产以提升性能。"
            )
        # 加载 TSV 并过滤到已存在于 DB 的概念
        existing_ids = {row[0] for row in session.query(Concept.id).all()}
        raw_entries = _parse_mapping_file(tsv_path, lang_id)
        return {
            entry["word_form"].lower(): entry["concept_id"]
            for entry in raw_entries
            if entry["concept_id"] in existing_ids
        }

    if context:
        context.log.warning(
            f"⚠️ [{lang_id.upper()}] 无官方 Concepticon mapping 文件，DB 也无数据。"
            f"諷确认 mine_kaikki_translations_to_pg 已运行。"
        )
    return {}


@asset(
    group_name="transformers",
    description="榨干 Kaikki JSON 的每一滴价值，提取发音、释义、例句入仓",
    deps=["kaikki_to_mongo", "seed_concepticon_to_pg", "seed_languages_to_pg",
          "seed_concepticon_mappings_to_pg",   # Tier-1 官方锚点
          "mine_kaikki_translations_to_pg"]    # Tier-2 翻译桥接
)
def mongo_to_pg_words(context: AssetExecutionContext, mongo: MongoResource, pg: PostgresResource) -> MaterializeResult:
    active_langs = load_active_sprint_languages()
    db = mongo.get_db()
    engine = pg.get_engine()
    stats = {}

    with Session(engine) as session:
        for lang_conf in active_langs:
            lang_id = lang_conf["lang_id"]
            
            # 🛡️ 架构师防线：装载当前语言专属的语义锚点雷达（含自愈兜底）
            concept_map = load_language_concept_map(session, lang_id, context)
            if not concept_map:
                context.log.error(
                    f"❌ [{lang_id.upper()}] 概念映射完全为空！"
                    f"请先在 Dagster 中执行 seed_concepticon_mappings_to_pg 资产，"
                    f"或检查 mine_kaikki_translations_to_pg 是否运行成功。"
                )
                continue
            
            source_col = db[f"kaikki_raw_{lang_id}"]
            _REDIRECT_POS = ["soft-redirect", "redirect"]
            # 概念驱动查询：用 concept_map 的 ~7000 个词形做 $in 过滤
            # 替代全量扫描（280 万文档 → 直接命中 ~7000 类），理论提速 400x+
            query_forms = list(concept_map.keys())  # 已是 lowercase
            _concept_filter: dict = {
                "word": {"$in": query_forms},
                "pos": {"$nin": _REDIRECT_POS},
            }
            kaikki_lang_codes = lang_conf.get("kaikki_lang_codes", [])
            if kaikki_lang_codes:
                _concept_filter["lang_code"] = {"$in": kaikki_lang_codes}
            total_docs = source_col.count_documents(_concept_filter)

            cursor = source_col.find(_concept_filter, no_cursor_timeout=True, batch_size=5000)
            inserted_words = 0
            
            batches = {
                'words': [], 'senses': [], 'defs': [], 
                'sentences': [], 'links': [], 'dlq': []
            }
            
            try:
                for idx, doc in enumerate(cursor):
                    lemma = doc.get("word")
                    pos = doc.get("pos")
                    
                    if not lemma or not pos: continue
                    
                    # concept_map 键是 lowercase，$in 查询已确保匹配，但保留安全检查
                    matched_concept_id = concept_map.get(lemma.lower())
                    if not matched_concept_id:
                        continue

                    # 简体化：zho 系语言全部转全简体入库，统一字形
                    if lang_id in _ZHO_LANG_IDS:
                        lemma = _to_simplified(lemma) or lemma
                        
                    try:
                        # ---------------------------------------------------------
                        # 🧬 提取 1: Word (发音、注音、音频)
                        # ---------------------------------------------------------
                        ipa, romanization, audio_url = _extract_sounds(
                            doc.get("sounds", []), lang_id
                        )

                        word_id = gen_id(lang_id, lemma, pos)
                        word_hash = doc.get("_openlex_etl_hash", "unknown")
                        
                        valid_word = WordSchema.model_validate({
                            "id": word_id, "lang_id": lang_id, "lemma": lemma, "pos": pos[:50],
                            "ipa": ipa[:255] if ipa else None,
                            "romanization": romanization[:255] if romanization else None,
                            "audio_url": audio_url[:1000] if audio_url else None,
                            "source_name": "Kaikki", "source_reference": word_hash
                        })
                        batches['words'].append(valid_word.model_dump())
                        
                        # ---------------------------------------------------------
                        # 🔗 提取 2: WordSense (关联概念)
                        # ---------------------------------------------------------
                        sense_id = gen_id("sense", word_id, matched_concept_id)
                        valid_sense = WordSenseSchema.model_validate({
                            "id": sense_id, "word_id": word_id, 
                            "concept_id": matched_concept_id, "is_primary": True
                        })
                        batches['senses'].append(valid_sense.model_dump())
                        
                        # ---------------------------------------------------------
                        # 📖 提取 3: 释义 (Definitions) & 例句 (Examples)
                        # ---------------------------------------------------------
                        senses_list = doc.get("senses", [])
                        for s in senses_list:
                            glosses = s.get("glosses", [])
                            for g in glosses:
                                if not g: continue
                                def_id = gen_id("def", sense_id, g[:50])
                                valid_def = ConceptDefinitionSchema.model_validate({
                                    "id": def_id, "word_sense_id": sense_id, "lang_id": lang_id,
                                    "definition_text": _to_simplified(g) if lang_id in _ZHO_LANG_IDS else g,
                                    "source_reference": word_hash
                                })
                                batches['defs'].append(valid_def.model_dump())
                                
                            examples = s.get("examples", [])
                            for ex in examples:
                                text = ex.get("text")
                                translation = ex.get("english")
                                if not text: continue
                                
                                sentence_id = gen_id("sent", lang_id, text[:50])
                                valid_sent = ExampleSentenceSchema.model_validate({
                                    "id": sentence_id, "lang_id": lang_id, "text": text,
                                    "translation_text": translation, "source_reference": word_hash
                                })
                                batches['sentences'].append(valid_sent.model_dump())
                                
                                # 🎯 架构师防线：在例句中精确定位 lemma 的字符级锚点
                                # 先尝试精确匹配，再尝试大小写不敏感匹配，均失败则回落到首位
                                pos = text.find(lemma)
                                if pos == -1:
                                    pos = text.lower().find(lemma.lower())
                                if pos != -1:
                                    span_start = pos
                                    span_end = pos + len(lemma)
                                else:
                                    # 回落策略：lemma 可能在例句中以变形形式出现
                                    span_start = 0
                                    span_end = len(lemma)
                                
                                valid_link = SentenceWordLinkSchema.model_validate({
                                    "sentence_id": sentence_id, "word_id": word_id,
                                    "span_start": span_start, "span_end": span_end
                                })
                                batches['links'].append(valid_link.model_dump())

                        inserted_words += 1
                        
                    except ValidationError as e:
                        # 踢入死信队列
                        batches['dlq'].append(UnresolvedAlignmentSchema.model_validate({
                            "concept_id": matched_concept_id, "lang_id": lang_id,
                            "failed_word_form": lemma, "gloss": lemma, 
                            "source_reference": doc.get("_openlex_etl_hash", "unknown")
                        }).model_dump())
                        
                    # 并发冲刷
                    total_batch_size = sum(len(v) for v in batches.values())
                    if total_batch_size >= 5000:
                        flush_batches(session, batches)
                        context.log.info(f"⏳ [{lang_id.upper()}] 深度抽取中... 进度: {idx}/{total_docs} 词汇")
                        
                # 扫尾
                flush_batches(session, batches)
                    
            finally:
                cursor.close()
                
            context.log.info(f"🎉 {lang_id.upper()} 全量血肉提取完成！成功挂载 {inserted_words} 个富文本核心词汇。")
            stats[lang_id] = inserted_words

    return MaterializeResult(metadata={"enriched_stats": MetadataValue.json(stats)})