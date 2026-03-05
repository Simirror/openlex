"""
classifier.py
通过 Wikidata P31/P279 推导每个概念的权威分类，与 CSV 人工分类进行比对。

映射策略：
  对每个 QID 的 P31/P279 类型 QID 集合，逐一查询 CATEGORY_RULES 映射表，
  首个命中的规则即为该条目的 wikidata_category。
  若多条规则命中，优先取列表靠前（更具体）的规则。
"""

import pandas as pd
from tqdm import tqdm
from sparql import query_p31_types, BATCH_SIZE

# ---------------------------------------------------------------------------
# 映射表：Wikidata 类型 QID  →  本项目分类名称
# 越靠前的规则优先级越高（更具体）
# ---------------------------------------------------------------------------
CATEGORY_RULES: list[tuple[str, str]] = [
    # ── 语法骨架与交际用语 ──────────────────────────────────────────────────
    ("Q36224",    "语法骨架与交际用语"),   # pronoun
    ("Q36484",    "语法骨架与交际用语"),   # conjunction
    ("Q4833830",  "语法骨架与交际用语"),   # preposition
    ("Q380057",   "语法骨架与交际用语"),   # adverb
    ("Q83034",    "语法骨架与交际用语"),   # interjection
    ("Q146078",   "语法骨架与交际用语"),   # grammatical case
    ("Q980357",   "语法骨架与交际用语"),   # grammatical category
    ("Q29068705", "语法骨架与交际用语"),   # greeting
    ("Q82042",    "语法骨架与交际用语"),   # determiner
    ("Q184511",   "语法骨架与交际用语"),   # grammatical particle
    ("Q192613",   "语法骨架与交际用语"),   # logical connective
    ("Q21714344", "语法骨架与交际用语"),   # first-person pronoun

    # ── 自然与地理 ───────────────────────────────────────────────────────────
    ("Q6256",    "自然与地理"),  # country
    ("Q3624078", "自然与地理"),  # sovereign state
    ("Q5107",    "自然与地理"),  # continent
    ("Q9430",    "自然与地理"),  # ocean
    ("Q4022",    "自然与地理"),  # river
    ("Q23397",   "自然与地理"),  # lake
    ("Q8502",    "自然与地理"),  # mountain
    ("Q23442",   "自然与地理"),  # island
    ("Q82794",   "自然与地理"),  # geographic region
    ("Q2221906", "自然与地理"),  # geographic location
    ("Q271669",  "自然与地理"),  # landform
    ("Q634",     "自然与地理"),  # planet
    ("Q523",     "自然与地理"),  # star
    ("Q6999",    "自然与地理"),  # astronomical object
    ("Q11344",   "自然与地理"),  # chemical element
    ("Q130019",  "自然与地理"),  # weather phenomenon
    ("Q1322005", "自然与地理"),  # natural phenomenon
    ("Q214609",  "自然与地理"),  # material
    ("Q483654",  "自然与地理"),  # natural resource
    ("Q2471293", "自然与地理"),  # compass direction
    ("Q736",     "自然与地理"),  # season

    # ── 生物：动植物 ─────────────────────────────────────────────────────────
    ("Q16521",  "生物：动植物"),  # taxon
    ("Q38829",  "生物：动植物"),  # subspecies
    ("Q729",    "生物：动植物"),  # animal
    ("Q7377",   "生物：动植物"),  # mammal
    ("Q5113",   "生物：动植物"),  # bird
    ("Q152",    "生物：动植物"),  # fish
    ("Q10884",  "生物：动植物"),  # tree
    ("Q756",    "生物：动植物"),  # plant
    ("Q11004",  "生物：动植物"),  # vegetable
    ("Q1364",   "生物：动植物"),  # fruit
    ("Q506",    "生物：动植物"),  # flower
    ("Q11319",  "生物：动植物"),  # insect
    ("Q10843",  "生物：动植物"),  # reptile
    ("Q25324",  "生物：动植物"),  # marine animal
    ("Q19088",  "生物：动植物"),  # crustacean

    # ── 人类与身体 ───────────────────────────────────────────────────────────
    ("Q180892",  "人类与身体"),  # body part
    ("Q712378",  "人类与身体"),  # organ
    ("Q4936952", "人类与身体"),  # anatomical structure
    ("Q7365",    "人类与身体"),  # muscle
    ("Q18563",   "人类与身体"),  # bone
    ("Q11229",   "人类与身体"),  # sense
    ("Q7187",    "人类与身体"),  # gene (fallback)
    ("Q5",       "人类与身体"),  # human

    # ── 饮食与烹饪 ───────────────────────────────────────────────────────────
    ("Q2095",    "饮食与烹饪"),  # food
    ("Q746549",  "饮食与烹饪"),  # dish
    ("Q40050",   "饮食与烹饪"),  # drink / beverage
    ("Q2596997", "饮食与烹饪"),  # condiment
    ("Q42527",   "饮食与烹饪"),  # spice
    ("Q10675206","饮食与烹饪"),  # food ingredient
    ("Q1373986", "饮食与烹饪"),  # cooking utensil
    ("Q2217493", "饮食与烹饪"),  # food preparation
    ("Q179241",  "饮食与烹饪"),  # cuisine
    ("Q255289",  "饮食与烹饪"),  # snack

    # ── 日常生活与居住 ───────────────────────────────────────────────────────
    ("Q14745",   "日常生活与居住"),  # furniture
    ("Q212920",  "日常生活与居住"),  # home appliance
    ("Q180516",  "日常生活与居住"),  # room
    ("Q9684",    "日常生活与居住"),  # dwelling
    ("Q41176",   "日常生活与居住"),  # building
    ("Q391414",  "日常生活与居住"),  # architectural element
    ("Q97404",   "日常生活与居住"),  # stationery
    ("Q66738",   "日常生活与居住"),  # household object
    ("Q2095227", "日常生活与居住"),  # hygiene product
    ("Q1631107", "日常生活与居住"),  # cleaning product

    # ── 服饰与穿戴 ───────────────────────────────────────────────────────────
    ("Q11460",  "服饰与穿戴"),  # clothing
    ("Q60192",  "服饰与穿戴"),  # footwear
    ("Q2075",   "服饰与穿戴"),  # fashion accessory
    ("Q28823",  "服饰与穿戴"),  # textile
    ("Q14952",  "服饰与穿戴"),  # hat
    ("Q844947", "服饰与穿戴"),  # jewellery
    ("Q131151", "服饰与穿戴"),  # garment
    ("Q80151",  "服饰与穿戴"),  # handbag

    # ── 社会、城市与交通 ─────────────────────────────────────────────────────
    ("Q42889",    "社会、城市与交通"),  # vehicle
    ("Q334166",   "社会、城市与交通"),  # mode of transport
    ("Q728937",   "社会、城市与交通"),  # motor vehicle
    ("Q11442",    "社会、城市与交通"),  # aircraft
    ("Q11446",    "社会、城市与交通"),  # ship
    ("Q34442",    "社会、城市与交通"),  # road
    ("Q1244945",  "社会、城市与交通"),  # public place
    ("Q28640",    "社会、城市与交通"),  # profession
    ("Q12737077", "社会、城市与交通"),  # occupation
    ("Q43229",    "社会、城市与交通"),  # organization
    ("Q194166",   "社会、城市与交通"),  # public transport
    ("Q515",      "社会、城市与交通"),  # city

    # ── 科学、技术与工具 ─────────────────────────────────────────────────────
    ("Q39546",   "科学、技术与工具"),  # tool
    ("Q2858615", "科学、技术与工具"),  # electronic device
    ("Q16334295","科学、技术与工具"),  # measuring instrument
    ("Q47574",   "科学、技术与工具"),  # unit of measurement
    ("Q12503",   "科学、技术与工具"),  # geometric shape
    ("Q1075",    "科学、技术与工具"),  # color
    ("Q11016",   "科学、技术与工具"),  # technology
    ("Q395",     "科学、技术与工具"),  # mathematics
    ("Q7094076", "科学、技术与工具"),  # computer software
    ("Q68",      "科学、技术与工具"),  # computer
    ("Q1371442", "科学、技术与工具"),  # hardware
    ("Q15706913","科学、技术与工具"),  # number

    # ── 文化、艺术与娱乐 ─────────────────────────────────────────────────────
    ("Q349",     "文化、艺术与娱乐"),  # sport
    ("Q11410",   "文化、艺术与娱乐"),  # game
    ("Q34379",   "文化、艺术与娱乐"),  # musical instrument
    ("Q1792379", "文化、艺术与娱乐"),  # art form
    ("Q638",     "文化、艺术与娱乐"),  # music
    ("Q11424",   "文化、艺术与娱乐"),  # film
    ("Q173799",  "文化、艺术与娱乐"),  # entertainment
    ("Q900802",  "文化、艺术与娱乐"),  # leisure
    ("Q184485",  "文化、艺术与娱乐"),  # festival

    # ── 商业、经济与职业进阶 ─────────────────────────────────────────────────
    ("Q4830453", "商业、经济与职业进阶"),  # business
    ("Q8134",    "商业、经济与职业进阶"),  # economics
    ("Q601401",  "商业、经济与职业进阶"),  # trade
    ("Q43015",   "商业、经济与职业进阶"),  # financial instrument
    ("Q729963",  "商业、经济与职业进阶"),  # market
    ("Q11028",   "商业、经济与职业进阶"),  # information
    ("Q12134",   "商业、经济与职业进阶"),  # bank

    # ── 社会、政治与法律概念 ─────────────────────────────────────────────────
    ("Q7748",    "社会、政治与法律概念"),  # law
    ("Q780687",  "社会、政治与法律概念"),  # right
    ("Q1752346", "社会、政治与法律概念"),  # government
    ("Q7799586", "社会、政治与法律概念"),  # political concept
    ("Q83267",   "社会、政治与法律概念"),  # crime
    ("Q3415148", "社会、政治与法律概念"),  # social concept
    ("Q7197",    "社会、政治与法律概念"),  # political party
    ("Q189539",  "社会、政治与法律概念"),  # treaty

    # ── 沟通、信息与媒体进阶 ─────────────────────────────────────────────────
    ("Q11024",   "沟通、信息与媒体进阶"),  # communication
    ("Q340169",  "沟通、信息与媒体进阶"),  # media
    ("Q34770",   "沟通、信息与媒体进阶"),  # language
    ("Q732577",  "沟通、信息与媒体进阶"),  # publication
    ("Q202833",  "沟通、信息与媒体进阶"),  # social media
    ("Q1331049", "沟通、信息与媒体进阶"),  # broadcast media

    # ── 基础抽象概念 ─────────────────────────────────────────────────────────
    ("Q1914636", "基础抽象概念"),  # action
    ("Q937228",  "基础抽象概念"),  # property
    ("Q758978",  "基础抽象概念"),  # attribute
    ("Q9415",    "基础抽象概念"),  # emotion
    ("Q3505845", "基础抽象概念"),  # state
    ("Q11471",   "基础抽象概念"),  # time
    ("Q1216544", "基础抽象概念"),  # spatial relation
    ("Q205782",  "基础抽象概念"),  # mental process
    ("Q7187",    "基础抽象概念"),  # concept (very generic fallback)
]

# 构造快速查找：type_qid → category
_TYPE_TO_CATEGORY: dict[str, str] = {}
for _type_qid, _cat in CATEGORY_RULES:
    _TYPE_TO_CATEGORY.setdefault(_type_qid, _cat)


def _infer_category(type_qids: list[str]) -> str:
    """根据 P31/P279 类型 QID 列表，按优先级推断分类。"""
    for _type_qid, _cat in CATEGORY_RULES:
        if _type_qid in type_qids:
            return _cat
    return "未知"


def run_classification(df: pd.DataFrame) -> pd.DataFrame:
    """
    对 df 中所有 QID 查询 P31/P279，推断 wikidata_category，并与 CSV 分类比对。

    新增列:
      wikidata_p31_types, wikidata_category, category_match
    """
    all_qids = df["Wikidata_ID"].tolist()
    unique_qids = list(dict.fromkeys(all_qids))

    type_data: dict[str, list[str]] = {}
    batches = [unique_qids[i : i + BATCH_SIZE] for i in range(0, len(unique_qids), BATCH_SIZE)]

    with tqdm(total=len(batches), desc="[2/3] 查询 P31/P279 类型", unit="批") as pbar:
        for batch in batches:
            type_data.update(query_p31_types(batch))
            pbar.update(1)

    rows_types    = []
    rows_wd_cat   = []
    rows_cat_match = []

    for _, row in tqdm(df.iterrows(), total=len(df), desc="[2/3] 推断分类", unit="条", leave=False):
        qid     = row["Wikidata_ID"]
        csv_cat = row["分类"]
        types   = type_data.get(qid, [])

        wd_cat = _infer_category(types)
        match  = (wd_cat == csv_cat) if wd_cat != "未知" else None  # None = 无法判断

        rows_types.append(" | ".join(types[:10]))  # 最多显示10个类型
        rows_wd_cat.append(wd_cat)
        rows_cat_match.append(
            "YES" if match is True else ("NO" if match is False else "UNKNOWN")
        )

    df = df.copy()
    df["wikidata_p31_types"]  = rows_types
    df["wikidata_category"]   = rows_wd_cat
    df["category_match"]      = rows_cat_match

    yes = rows_cat_match.count("YES")
    no  = rows_cat_match.count("NO")
    unk = rows_cat_match.count("UNKNOWN")
    print(f"[Classifier] 分类一致={yes}  不一致={no}  未知={unk}")
    return df
