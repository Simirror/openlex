
---

# 🏛️ OpenLex Master Schema Reference (v2.0)

## 0. 核心架构拓扑 (Architecture Topology)

- **模型:** 星型拓扑 (Star Topology) / 语义枢纽模式 (Semantic Hub)
- **核心逻辑:** 语言之间不直接互译，而是通过 **"Concept (概念)"** 和
  **"SentenceGroup (句簇)"** 进行中转。
- **文件格式:** SQLite 3 (带有 FTS5 扩展) 

---

## 1. Meta Domain (项目元数据)

_管理整个词典的规则、版本和基础语言学定义。_

### 1.1 `manifest` (系统清单)

| Field     | Type      | Description                               | Game/SDK Usage               |
| --------- | --------- | ----------------------------------------- | ---------------------------- |
| **key**   | TEXT (PK) | 配置键 (e.g., `schema_ver`, `build_date`) | SDK 握手检查，热更新版本对比 |
| **value** | TEXT      | 配置值                                    | -                            |

### 1.2 `languages` (语言定义)

| Field           | Type      | Description                             | Game/SDK Usage           |
| --------------- | --------- | --------------------------------------- | ------------------------ |
| **iso_code**    | TEXT (PK) | ISO 639-3 标准代码 (e.g., `eng`, `jpn`) | 唯一语言标识             |
| **native_name** | TEXT      | 语言的原生名称                          | 语言切换菜单显示         |
| **direction**   | TEXT      | `ltr` (左到右) 或 `rtl`                 | UI 布局适配 (如阿拉伯语) |
| **family**      | TEXT      | 语系 (e.g., `Romance`)                  | 推荐“相似语言”课程       |

### 1.3 `scripts` (书写系统/字母表)

| Field            | Type      | Description                 | Game/SDK Usage                 |
| ---------------- | --------- | --------------------------- | ------------------------------ |
| **id**           | INT (PK)  |                             |                                |
| **lang_code**    | TEXT (FK) | 归属语言                    |                                |
| **char**         | TEXT      | 字符 (e.g., `a`, `あ`, `Ω`) | **[Game]** 字母识别卡片        |
| **name**         | TEXT      | 字符名 (e.g., `Alpha`)      | 提示信息                       |
| **stroke_count** | INT       | 笔画数                      | **[Game]** 难度分级 / 书写练习 |
| **meta_data**    | JSON      | SVG路径, 笔顺数据           | **[Game]** 前端渲染写字动画    |

### 1.4 `notation_systems` (注音方案)

| Field    | Type     | Description                  | Game/SDK Usage           |
| -------- | -------- | ---------------------------- | ------------------------ |
| **id**   | INT (PK) |                              |                          |
| **name** | TEXT     | 方案名 (IPA, Pinyin, Zhuyin) | 允许用户切换注音显示偏好 |

---

## 2. Semantic Hub (语义枢纽)

_跨语言的核心连接点，处理“意义”而非“拼写”。_

### 2.1 `concepts` (概念实体)

| Field                | Type     | Description                        | Game/SDK Usage                     |
| -------------------- | -------- | ---------------------------------- | ---------------------------------- |
| **id**               | INT (PK) | 全局唯一的意义ID                   | 跨语言互译的中转锚点               |
| **category**         | TEXT     | 语法分类 (noun, verb, adj)         | **[Game]** 词性分类游戏            |
| **image_id**         | INT      | 通用概念图                         | **[Game]** 看图识词 (Flashcards)   |
| **emoji**            | TEXT     | 视觉图标 (e.g., 🍎)                | UI 快速装饰                        |
| **metadata_payload** | JSON     | **关键扩展**: 颜色码, 学名, 度量衡 | **[Game]** 动态UI变色 / 专业知识题 |
| **domain_tags**      | JSON     | 标签 `["medical", "hsk1"]`         | **[Game]** 专项词汇关卡生成        |

### 2.2 `concept_definitions` (多语言释义)

| Field               | Type      | Description    | Game/SDK Usage          |
| ------------------- | --------- | -------------- | ----------------------- |
| **id**              | INT (PK)  |                |                         |
| **concept_id**      | INT (FK)  | 归属概念       |                         |
| **lang_code**       | TEXT (FK) | 释义的目标语言 |                         |
| **definition_text** | TEXT      | 释义内容       | **[Game]** 根据解释猜词 |

---

## 3. Lexical Domain (词汇实体)

_具体的单词数据，包含拼写、发音和分级。_

### 3.1 `words` (词条 Lemma)

| Field                  | Type     | Description                              | Game/SDK Usage                      |
| ---------------------- | -------- | ---------------------------------------- | ----------------------------------- |
| **id**                 | INT (PK) |                                          |                                     |
| **text**               | TEXT     | 单词拼写 (e.g., `run`)                   |                                     |
| **proficiency_levels** | JSON     | **关键扩展**: `{"CEFR": "A1", "HSK": 1}` | **[Game]** 难度筛选 / 用户定级测试  |
| **preview_payload**    | JSON     | **性能优化**: 包含简略释义、主音标       | **[SDK]** 列表页 O(1) 渲染，无 JOIN |
| **frequency_rank**     | INT      | 词频排名                                 | **[Game]** 优先出高频词             |

### 3.2 `word_inflections` (变形词索引)

| Field              | Type         | Description                    | Game/SDK Usage              |
| ------------------ | ------------ | ------------------------------ | --------------------------- |
| **inflected_form** | TEXT (Index) | 变形写法 (e.g., `ran`, `mice`) | **[Search]** 搜索重定向<br> |

<br>**[Game]** 填空题答案校验 | | **grammatical_tag** | TEXT | 语法标记 (past,
plural) | **[Game]** 语法专项训练 |

### 3.3 `word_concepts` (词-义 桥梁)

| Field                  | Type     | Description                    | Game/SDK Usage                      |
| ---------------------- | -------- | ------------------------------ | ----------------------------------- |
| **id**                 | INT (PK) |                                |                                     |
| **word_id**            | INT (FK) |                                |                                     |
| **concept_id**         | INT (FK) |                                |                                     |
| **semantic_intensity** | FLOAT    | **关键扩展**: 强度值 (0.0-1.0) | **[Game]** 程度排序题 (Big -> Huge) |
| **is_primary**         | BOOL     | 是否为该概念首选词             | 默认显示控制                        |
| **nuance_tag**         | TEXT     | 细微差别 (e.g., "formal")      | **[Game]** 语体辨析题               |

### 3.4 `word_phonetics` (发音详情)

| Field         | Type | Description              | Game/SDK Usage          |
| ------------- | ---- | ------------------------ | ----------------------- |
| **raw_text**  | TEXT | 显示文本 (e.g., `/rʌn/`) |                         |
| **audio_id**  | INT  | 发音文件ID               |                         |
| **syllables** | JSON | 音节数组 `["a", "pple"]` | **[Game]** 音节拼凑游戏 |

---

## 4. Context Domain (语境)

_例句与翻译，支持对齐和高亮。_

### 4.1 `sentence_groups` (例句簇)

| Field  | Type     | Description | Game/SDK Usage             |
| ------ | -------- | ----------- | -------------------------- |
| **id** | INT (PK) |             | 链接同一句话的不同语言版本 |

### 4.2 `sentences` (具体例句)

| Field              | Type     | Description                                           | Game/SDK Usage                        |
| ------------------ | -------- | ----------------------------------------------------- | ------------------------------------- |
| **group_id**       | INT (FK) |                                                       |                                       |
| **text**           | TEXT     | 例句内容                                              |                                       |
| **semantic_spans** | JSON     | **关键扩展**: 核心词位置 `{concept_id: [start, end]}` | **[Game]** 自动挖空生成填空题 (Cloze) |
| **alignment_data** | JSON     | **关键扩展**: 音频对齐 `[{word, start, end}]`         | **[Game]** 卡拉OK式高亮 / 点击发音    |

---

## 5. Graph & Relations (关系图谱)

_用于推理和干扰项生成。_

### 5.1 `word_relations` (词汇关系)

| Field             | Type  | Description                       | Game/SDK Usage                        |
| ----------------- | ----- | --------------------------------- | ------------------------------------- |
| **relation_type** | TEXT  | `synonym`, `antonym`, `confusing` | **[Game]** 生成干扰选项 (Distractors) |
| **weight**        | FLOAT | 关系紧密程度                      | 推荐算法                              |

### 5.2 `components` & `word_components` (构词法)

| Field       | Type | Description              | Game/SDK Usage               |
| ----------- | ---- | ------------------------ | ---------------------------- |
| **text**    | TEXT | 词根/词缀 (e.g., `bio-`) | **[Game]** 猜词根 / 单词拆解 |
| **meaning** | TEXT | 含义                     |                              |

---

## 6. Assets & Search (资源与索引)

### 6.1 `resources` (媒体资源库)

| Field          | Type | Description      | Game/SDK Usage |
| -------------- | ---- | ---------------- | -------------- |
| **type**       | TEXT | `image`, `audio` | 资源按需加载   |
| **local_path** | TEXT | 相对路径         | SDK 资源定位   |

### 6.2 `search_index` (FTS5 虚拟表)

| Field       | Type | Description          | Game/SDK Usage                    |
| ----------- | ---- | -------------------- | --------------------------------- |
| **content** | TEXT | 包含原词、拼音、释义 | **[Search]** 全文检索，毫秒级响应 |

---


### 7. Phonology Domain (发音教学模块)

*专门用于存储 IPA、拼音、假名等发音单元的教学数据，包括口型、发音部位和易混淆对。*

#### 7.1 `phonemes` (音素/发音单元表)

这是音标学习的核心。

| Field | Type | Description | Game/SDK Usage |
| --- | --- | --- | --- |
| **id** | INT (PK) |  |  |
| **lang_code** | TEXT (FK) | 归属语言 |  |
| **symbol** | TEXT | 音标符号 (e.g., `/θ/`, `b`, `ang`) | 显示的核心 |
| **name** | TEXT | 通俗名称 (e.g., "咬舌音", "前鼻音") | 教学标题 |
| **group_category** | TEXT | 分组 (e.g., `monophthong`(单元音), `initial`(声母)) | **[UI]** 也就是音标表的分类Tab |
| **attributes** | JSON | 发音特征 `{ "voicing": "voiced", "place": "dental" }` | **[Game]** 专业的语言学分类筛选 |
| **description** | TEXT | 发音要领文本 | 教学详情页 |

#### 7.2 `phoneme_resources` (发音多媒体教学)

音标学习需要大量的富媒体资源。

| Field | Type | Description | Game/SDK Usage |
| --- | --- | --- | --- |
| **id** | INT (PK) |  |  |
| **phoneme_id** | INT (FK) |  |  |
| **type** | TEXT | `audio_standard` (标准音), `video_mouth` (口型视频), `image_mouth_side` (侧面解剖图), `image_mouth_front` (正面口型图) | **[Game]** 3D口型演示 / 听音辨位 |
| **resource_path** | TEXT | 资源路径 |  |

#### 7.3 `phoneme_relations` (易混音/对比教学)

这是生成“听音辨义”游戏的核心数据。

| Field | Type | Description | Game/SDK Usage |
| --- | --- | --- | --- |
| **id** | INT (PK) |  |  |
| **source_id** | INT (FK) | 音素 A (e.g., `/l/`) |  |
| **target_id** | INT (FK) | 音素 B (e.g., `/r/`) |  |
| **relation_type** | TEXT | `confusing` (易混), `minimal_pair` (最小对立体) | **[Game]** 针对日本用户生成 L/R 辨析题 |
| **description** | TEXT | 区别说明 (e.g., "舌尖不需要卷起 vs 需要卷起") | 错误解析页面的提示 (Tip) |

#### 7.4 `phoneme_examples` (发音例词)

学习音标时，不能只听音，要结合典型单词。虽然我们可以从 `words` 表搜，但人工精选的“教学例词”效果更好。

| Field | Type | Description | Game/SDK Usage |
| --- | --- | --- | --- |
| **phoneme_id** | INT (FK) |  |  |
| **word_id** | INT (FK) | 关联的单词 (e.g., "Think") | 点击跳转到单词详情 |
| **position** | TEXT | `initial` (词首), `medial` (词中), `final` (词尾) | **[UI]** 展示该音素在不同位置的发音变化 |

---


