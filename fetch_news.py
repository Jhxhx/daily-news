# -*- coding: utf-8 -*-
"""
每日资讯 · 通用高质量抓取脚本（v4，2026-12-07）
v4：① 新增中新网文化频道（sources.txt）；② 接入卫星通讯社 HTML 首页为真实第二来源，
     并由链接路径 /YYYYMMDD/ 提取日期，接上 24 小时时效过滤；③ _meta 新增 sourceHealth
     记录每个源的抓取/时效通过/入库数量，失效可见；④ 每条新闻带 source 字段，网页端对
     卫星社条目显式标注来源，便于读者判断立场。
零依赖：只用 Python 标准库，不需要 pip install。
产物：news.json（字段与网页「数据源地址」完全对应：id / cat / t / s / tags / url / chk）

筛选逻辑（通用版，不绑定任何个人画像）：
  总分 100 = 来源权威 25 + 多源交叉 25 + 重大性 25 + 信息完整 15 + 时效 10
  - 多源交叉：同一事件被多个不同来源报道，是客观的重要性信号，权重最高之一
  - 重大性：中央决策词、首次/全面等信号词、高影响类别、数字信息密度
  - 类别配额：每类最多 6 条、优先覆盖全部 16 类，保证拓展部分有多样性

硬规则（v3 强化）：
1. 只收录原链接可访问（HTTP 200）的条目，失效条目不入库。
2. 标题、摘要原样取自来源，不改写、不编造、不补造时间。
3. 【新】只收录近 24 小时内发布的条目；没有发布时间的一律丢弃（防止旧存档混入）。
4. 【新】同一事件的不同标题（转载/改写）用 2-gram 重合 + 稀有专名双重判定去重。
5. 【新】会议通稿、宣传稿、栏目观察类词表剔除。
6. 中文标题、营销词/标题党/过短标题直接剔除；分类与标签只用固定名词词表。
"""
import json, re, html, hashlib, os, urllib.request, urllib.error
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

BASE = os.path.dirname(os.path.abspath(__file__))
SOURCES = os.path.join(BASE, "sources.txt")
OUTPUT = os.path.join(BASE, "news.json")
MAX_ITEMS = 50          # 入库总数（网页端每天最多显示 20 条，留足筛选余量）
MAX_PER_CAT = 6         # 单一类别最多入库条数，防止一类刷屏
MAX_AGE_HOURS = 24      # 【v3】只收近 24 小时；无发布时间的直接丢弃
UA = "Mozilla/5.0 (compatible; DailyNewsBot/3.0; +https://github.com)"
TIMEOUT = 10

CATS = ['国际政治','经济金融','科技','能源','气候环境','公共卫生','教育','社会民生','文化','体育','安全防务','灾害事故','法律政策','交通','农业食品','城市发展']

# 每个类别的名词词表：既用于分类，也用于从标题中抽取名词标签
KW = {
 '国际政治': ['峰会','外交','会谈','联合国','总统','首相','总理','选举','制裁','外交部','访华','出访','会晤','建交','领土','主权','国会','议会','大使','地缘','中美','中俄','中欧','一带一路'],
 '经济金融': ['利率','通胀','关税','贸易','市场','基金','股市','央行','GDP','经济','金融','投资','消费','出口','进口','人民币','美元','财政','税收','楼市','企业','营收','增长','降息','加息','A股'],
 '科技': ['人工智能','芯片','模型','算法','半导体','数据','软件','机器人','量子','科技','技术','数字','互联网','算力','大模型','智能','科研','创新','专利','卫星','航天','空间站','开源','航展','大飞机','商用飞机','C919'],
 '能源': ['石油','天然气','电力','核能','光伏','风电','储能','油价','能源','电网','发电','用电','煤炭','新能源','电池','充电'],
 '气候环境': ['气候','环境','碳排放','污染','极端天气','冰川','生态','环保','减排','绿色','暴雨','高温','干旱','荒漠化','空气质量'],
 '公共卫生': ['疫情','疫苗','医院','疾病','医疗','健康','流感','卫生','药品','医保','疾控','医生','患者','传染病','保健'],
 '教育': ['教育','高校','大学','招生','考试','课程','学生','考研','保研','中小学','教师','校园','学历','毕业','就业','办学','支教'],
 '社会民生': ['住房','物价','工资','社保','养老','民生','就业','房价','租房','公积金','低保','收入','退休','医保','生活','消费','社区'],
 '文化': ['文化','电影','博物馆','艺术','文学','音乐','展览','文物','非遗','戏剧','书法','出版','旅游','景区','遗产','考古'],
 '体育': ['体育','赛事','球队','奥运','联赛','比赛','足球','篮球','乒乓','田径','游泳','夺冠','国家队','运动会','亚运','冬奥'],
 '安全防务': ['军事','国防','导弹','冲突','停火','战争','军演','部队','武器','军队','海警','边界','防卫','战机','军舰','误击','弹射','空军','海军','演习'],
 '灾害事故': ['地震','洪水','台风','火灾','事故','灾害','暴雨','灾情','救援','遇难','失联','塌方','爆炸','山火','泥石流','预警'],
 '法律政策': ['法律','法案','法规','监管','政策','法院','判决','司法','条例','规定','国务院','出台','实施','审议','通过','执法','检察'],
 '交通': ['高铁','航空','航班','铁路','公路','港口','地铁','机场','列车','高速','航线','通航','轨道交通','交通','大桥','隧道'],
 '农业食品': ['农业','粮食','食品','农产品','种植','农村','农民','耕地','粮价','渔业','养殖','食品安全','种业'],
 '城市发展': ['城市','都市圈','规划','智慧社区','市政','城镇化','城市群','老旧小区','城中村','新区','区域','协同发展']
}

# ---------- 高质量评分配置 ----------
SOURCE_TIER = [
    ('新华网',25), ('新华社',25), ('人民网',25), ('人民日报',25),
    ('中新网',25), ('中新社',25), ('央视',25), ('中央广电',25),
    ('卫星社',20)  # v4：正规通讯社，略低于中央级媒体，真实第二来源
]
MAJOR_DECISION = ['国务院','中央','中共中央','政治局','常委会','全国人大','两会','印发','发布',
                  '出台','颁布','施行','审议','通过','部署','决定','规划','方案','意见','条例','会议']
MAJOR_SIGNAL = ['首次','全面','重大','突破','历史','全球','世界','重磅','创纪录','大规模',
                '里程碑','战略','关键','最高','罕见']
HIGH_IMPACT = {'国际政治','经济金融','安全防务','法律政策','灾害事故','公共卫生'}
# 原营销词 + v3 新增：会议通稿/宣传稿/栏目观察
NOISE_WORDS = ['广告','推广','促销','优惠','福利','抽奖','招聘','彩票','带货','扫码',
               '敬请期待','预告','回顾','盘点','一图看懂','图解','点击','征集','征文',
               '先享价','限时','售价','万元起','预售','钜惠','直降','抢购','重磅上市',
               '答卷','同行者','全周期','齐聚','成立大会','委员会','产业园','座谈会',
               '签约','揭牌','启动仪式','荣获','颁奖','专访','献礼','致敬','风采',
               '纪实','特写','侧记','观察丨','活力涌现','澎湃','赋能','助力','谱写',
               '新篇','硕果','成绩单','代表了','圆满','隆重','热烈']
STOP_TOKENS = set(['的','了','在','是','和','与','为','对','从','到','将','把','被','及','等',
                   '中','新','年','月','日','中国','记者','报道','消息','表示','指出','强调',
                   '今日','昨天','上午','下午','目前','已经','相关','有关','一名','这一','一个',
                   '我们','他们','进行','通过','方面','来了','这是','那是','可以','能够'])


def strip_tags(s):
    if not s:
        return ''
    s = re.sub(r'<(script|style)[^>]*>.*?</\1>', ' ', s, flags=re.S | re.I)
    s = re.sub(r'<[^>]+>', ' ', s)
    s = html.unescape(s)
    return re.sub(r'\s+', ' ', s).strip()


def local(tag):
    return tag.split('}')[-1] if '}' in tag else tag


def children(el, name):
    return [c for c in el if local(c.tag) == name]


def child_text(el, name):
    for c in el:
        if local(c.tag) == name:
            return ''.join(c.itertext()).strip()
    return ''


def parse_time(s):
    if not s:
        return None
    try:
        d = parsedate_to_datetime(s)
        if d.tzinfo is None:
            d = d.replace(tzinfo=timezone.utc)
        return d.astimezone(timezone.utc)
    except Exception:
        pass
    for fmt in ('%Y-%m-%dT%H:%M:%S%z', '%Y-%m-%dT%H:%M:%SZ', '%Y-%m-%d %H:%M:%S'):
        try:
            d = datetime.strptime(s.strip()[:25], fmt)
            if d.tzinfo is None:
                d = d.replace(tzinfo=timezone.utc)
            return d.astimezone(timezone.utc)
        except Exception:
            continue
    # v4：卫星社从文章链接路径取到的是纯日期，按北京时间当天 00:00 计，接上 24 小时时效过滤
    try:
        d = datetime.strptime(s.strip()[:10], '%Y-%m-%d')
        return d.replace(tzinfo=timezone(timedelta(hours=8))).astimezone(timezone.utc)
    except Exception:
        pass
    return None


def check_link(url):
    """原链校验：先 HEAD，失败再 GET 读 1 字节。只认 HTTP 200。"""
    if not url or not url.lower().startswith(('http://', 'https://')):
        return False, '原链格式无效'
    for method in ('HEAD', 'GET'):
        try:
            req = urllib.request.Request(url, method=method, headers={'User-Agent': UA})
            with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
                if r.status == 200:
                    if method == 'GET':
                        r.read(1)
                    return True, '原链可访问 · ' + method + ' 200'
        except urllib.error.HTTPError as e:
            last = 'HTTP %s' % e.code
        except Exception as e:
            last = type(e).__name__
    return False, '原链不可访问 · ' + last


def read_sources():
    out = []
    try:
        with open(SOURCES, encoding='utf-8') as f:
            for line in f:
                line = line.strip()
                if not line or line.startswith('#') or '|' not in line:
                    continue
                name, url = line.split('|', 1)
                out.append((name.strip(), url.strip()))
    except Exception as e:
        print('读取信源失败:', e)
    return out


def parse_feed(name, url):
    items = []
    try:
        req = urllib.request.Request(url, headers={'User-Agent': UA})
        with urllib.request.urlopen(req, timeout=TIMEOUT) as r:
            data = r.read()
        root = ET.fromstring(data)
    except Exception as e:
        print('抓取失败 %s: %s' % (name, e))
        return items

    if local(root.tag) == 'feed':  # Atom
        entries = children(root, 'entry')
        for e in entries:
            link = ''
            for l in children(e, 'link'):
                if l.get('rel') in (None, 'alternate'):
                    link = l.get('href') or ''
                    break
            title = strip_tags(child_text(e, 'title'))
            summary = strip_tags(child_text(e, 'summary') or child_text(e, 'content'))
            published = child_text(e, 'published') or child_text(e, 'updated')
            items.append((title, link, summary, published))
    else:  # RSS 2.0
        for ch in children(root, 'channel'):
            for it in children(ch, 'item'):
                title = strip_tags(child_text(it, 'title'))
                link = child_text(it, 'link')
                summary = strip_tags(child_text(it, 'description'))
                published = child_text(it, 'pubDate') or child_text(it, 'date')
                items.append((title, link, summary, published))
    return items


SPUTNIK_NAME = '卫星社'
SPUTNIK_HOME = 'https://sputniknews.cn/'


def parse_sputnik_html(name, url):
    """【v4】卫星社首页不是 RSS，是 HTML。从 data-title + 邻近文章链接抽取标题/链接/日期。
    data-title 出现在 cell-main-photo__title 与 share 两处，按链接去重即可。
    日期从 /YYYYMMDD/ 路径取，转成 YYYY-MM-DD 交给 parse_time 按北京时间零点解析，
    因此只有当天与昨天的稿能通过 24 小时时效过滤，老专题会自动淘汰。"""
    items = []
    try:
        req = urllib.request.Request(url, headers={'User-Agent': UA})
        html_text = urllib.request.urlopen(req, timeout=TIMEOUT).read().decode('utf-8', 'ignore')
    except Exception as e:
        print('抓取失败 %s: %s' % (name, e))
        return items

    seen = set()
    for m in re.finditer(r'data-title="([^"]+)"', html_text):
        title = html.unescape(m.group(1)).strip()
        if not title or title in seen:
            continue
        seg = html_text[max(0, m.start() - 500):m.end() + 200]
        links = re.findall(r'href="([^"]*/(20\d{6})/\d+\.html)"', seg)
        if not links:
            continue
        href, ymd = links[-1]
        if href.startswith('http'):
            link = href
        else:
            link = 'https://sputniknews.cn' + (href if href.startswith('/') else '/' + href)
        try:
            published = datetime.strptime(ymd, '%Y%m%d').strftime('%Y-%m-%d')
        except Exception:
            continue
        seen.add(title)
        items.append((title, link, '', published))
    return items


def classify(text, title=''):
    """标题命中权重 3 倍，摘要命中权重 1，取最高分类。"""
    low = text.lower(); tl = title.lower()
    best, best_n = None, 0
    for cat, words in KW.items():
        n = 0
        for w in words:
            wl = w.lower()
            if wl in tl:
                n += 3
            elif wl in low:
                n += 1
        if n > best_n:
            best, best_n = cat, n
    return best or '社会民生'


def tags_of(text, cat):
    low = text.lower()
    found = [w for w in KW.get(cat, []) if w.lower() in low and len(w) >= 2]
    return found[:4] if found else [cat]


# ---------- 通用高质量评分 ----------
def source_score(name):
    for k, v in SOURCE_TIER:
        if k in name:
            return v
    return 12


def title_tokens(title):
    """【v3】标题切成中文 2-gram + 英数专名，用于多源比对与去重。
    2-gram 对不同断句的同一事件更稳健（例：'宣布成功组建政府' vs '成功组建以色列政府'）。"""
    out = set()
    for seg in re.findall(r'[\u4e00-\u9fff]+', title):
        for i in range(len(seg) - 1):
            g = seg[i:i + 2]
            if g not in STOP_TOKENS:
                out.add(g)
    for w in re.findall(r'[A-Za-z0-9][A-Za-z0-9\-]{1,}', title):
        out.add(w.lower())
    return out


def strong_tokens(title):
    """稀有专名：3 字符以上的英数串（F-16、MH370、C919 等）。
    同时把中文数字串（如 370）纳入，便于识别 MH370 / 马航370 这类同事件。"""
    out = {w.lower() for w in re.findall(r'[A-Za-z0-9][A-Za-z0-9\-]{2,}', title)}
    for w in re.findall(r'\d{3,}', title):
        out.add(w)
    # '马航370' 与 'MH370' 归一到同一指纹
    if '370' in out or 'mh370' in out:
        out.add('flight370')
    return out


def cross_source_scores(items):
    """同一事件被多个不同来源报道 = 客观重要性信号。"""
    n = len(items)
    scores = [0] * n
    toks = [it['_tok'] for it in items]
    for i in range(n):
        if not toks[i]:
            continue
        for j in range(i + 1, n):
            if items[i]['name'] == items[j]['name'] or not toks[j]:
                continue
            inter = len(toks[i] & toks[j])
            if inter < 3:
                continue
            union = len(toks[i] | toks[j])
            if union and inter / union >= 0.25:
                scores[i] = min(25, scores[i] + 12)
                scores[j] = min(25, scores[j] + 12)
    return scores


def major_score(item):
    text = item['title'] + ' ' + item['summary']
    s = 0
    if any(w in text for w in MAJOR_DECISION):
        s += 8
    if any(w in text for w in MAJOR_SIGNAL):
        s += 6
    if item['cat'] in HIGH_IMPACT:
        s += 6
    if re.search(r'\d', item['title']):
        s += 3
    if '《' in item['title'] or '》' in item['title']:
        s += 2
    return min(25, s)


def complete_score(item):
    s = 0
    if len(item['summary']) >= 30:
        s += 6
    elif len(item['summary']) >= 10:
        s += 3
    if item['dt']:
        s += 5
    L = len(item['title'])
    if 15 <= L <= 45:
        s += 4
    elif 10 <= L < 15:
        s += 2
    return s


def fresh_score(item, now):
    if not item['dt']:
        return 0
    h = (now - item['dt']).total_seconds() / 3600
    if h <= 12:
        return 10
    if h <= 24:
        return 8
    return 2


def is_noise(item):
    t = item['title']
    if len(t) < 10:
        return True
    if any(w in t for w in NOISE_WORDS):
        return True
    return False


def dedupe_similar(items):
    """【v3.1】同一事件的不同标题只保留分数最高那条。
    四条判定任一命中即去重：
      1) 2-gram 重合 ≥5 且 Jaccard ≥0.22（改写标题，如以色列组阁）
      2) 字符相似度 ≥0.45（转载标题）
      3) 同类 + 共享稀有专名（如 F-16 / 370）+ 2-gram 交集 ≥2
      4) 同类 + 2-gram 交集 ≥4（同事件不同表述，如'大雪停课'两组标题）
    items 已按分数降序。"""
    import difflib
    kept = []
    for it in items:
        tk = it['_tok']
        st = it['_strong']
        dup = False
        for k in kept:
            inter = len(tk & k['_tok'])
            union = len(tk | k['_tok'])
            jac = inter / union if union else 0
            if inter >= 5 and jac >= 0.22:
                dup = True
                break
            if difflib.SequenceMatcher(None, it['title'], k['title']).ratio() >= 0.45:
                dup = True
                break
            if it['cat'] == k['cat'] and st and (st & k['_strong']) and inter >= 2:
                dup = True
                break
            if it['cat'] == k['cat'] and inter >= 4:
                dup = True
                break
        if not dup:
            kept.append(it)
    return kept


def pick_diverse(scored, max_items=MAX_ITEMS, max_per_cat=MAX_PER_CAT):
    """先每类取 1 条保证覆盖，再按总分补齐，每类有限额。"""
    by_cat = {}
    for it in scored:
        by_cat.setdefault(it['cat'], []).append(it)
    picked = []
    cnt = {}
    for cat in CATS:
        if by_cat.get(cat):
            picked.append(by_cat[cat][0])
            cnt[cat] = 1
    rest = []
    for cat, arr in by_cat.items():
        rest.extend(arr[1:])
    rest.sort(key=lambda x: -x['score'])
    for it in rest:
        if len(picked) >= max_items:
            break
        c = cnt.get(it['cat'], 0)
        if c >= max_per_cat:
            continue
        picked.append(it)
        cnt[it['cat']] = c + 1
    picked.sort(key=lambda x: -x['score'])
    return picked, cnt


MIN_SECOND_SOURCE = 6   # v4：第二来源保底，避免单一来源通吃


def ensure_second_source(picked, deduped, min_n=MIN_SECOND_SOURCE):
    """v4：卫星社无摘要、时效按日期零点计，绝对分天然低于 RSS 源；
    若完全按分数排会被单一来源通吃。这里做来源保底：从候选中取分数最高的卫星社条目，
    替换掉已入库中全局分数最低、且同类不止一条的条目，保持总数不变、类别覆盖不丢。"""
    have = sum(1 for r in picked if r['name'] == SPUTNIK_NAME)
    if have >= min_n:
        return picked
    chosen = {id(r) for r in picked}
    cands = [r for r in deduped if r['name'] == SPUTNIK_NAME and id(r) not in chosen]
    if not cands:
        return picked
    need = min(min_n - have, len(cands))
    # 统计当前各类数量，确保不把某类唯一条目换掉
    cnt = {}
    for r in picked:
        cnt[r['cat']] = cnt.get(r['cat'], 0) + 1
    drop = []
    for r in sorted(picked, key=lambda x: x['score']):
        if len(drop) >= need:
            break
        if r['name'] == SPUTNIK_NAME or cnt.get(r['cat'], 0) <= 1:
            continue
        drop.append(r)
        cnt[r['cat']] -= 1
    for r in drop:
        picked.remove(r)
    picked.extend(cands[:need])
    picked.sort(key=lambda x: -x['score'])
    return picked


def main():
    now = datetime.now(timezone.utc)
    raw = []
    seen = set()
    dropped_no_time = 0
    dropped_old = 0
    all_sources = read_sources() + [(SPUTNIK_NAME, SPUTNIK_HOME)]  # v4：真实第二来源
    health = {}
    for name, url in all_sources:
        health[name] = {'fetched': 0, 'timeOk': 0, 'linkOk': 0, 'included': 0}
        parsed = parse_sputnik_html(name, url) if name == SPUTNIK_NAME else parse_feed(name, url)
        for title, link, summary, published in parsed:
            if not title or not link:
                continue
            if not re.search(r'[\u4e00-\u9fff]', title):
                continue
            key = link.split('?')[0].rstrip('/')
            if key in seen:
                continue
            seen.add(key)
            health[name]['fetched'] += 1
            dt = parse_time(published)
            # 【v3 硬过滤】无发布时间或超过 24 小时的一律不入库
            if not dt:
                dropped_no_time += 1
                continue
            if dt > now + timedelta(hours=2):
                dropped_no_time += 1
                continue
            if now - dt > timedelta(hours=MAX_AGE_HOURS):
                dropped_old += 1
                continue
            health[name]['timeOk'] += 1
            raw.append({'name': name, 'title': title, 'link': link,
                        'summary': summary, 'dt': dt, 'published': published})

    # 原链校验并发跑，只保留可访问的
    checked = []
    with ThreadPoolExecutor(max_workers=8) as ex:
        futures = {ex.submit(check_link, r['link']): r for r in raw}
        for fu in as_completed(futures):
            r = futures[fu]
            ok, note = fu.result()
            if not ok:
                continue
            r['chk'] = note + ' · 来源 ' + r['name'] + ' · 校验 ' + datetime.now(timezone(timedelta(hours=8))).strftime('%Y-%m-%d %H:%M')
            health[r['name']]['linkOk'] += 1
            checked.append(r)

    # 预计算 token（去重和多源交叉都要用）
    for r in checked:
        r['_tok'] = title_tokens(r['title'])
        r['_strong'] = strong_tokens(r['title'])
        r['cat'] = classify(r['title'] + ' ' + r['summary'], r['title'])

    cross = cross_source_scores(checked)
    for r, c in zip(checked, cross):
        if is_noise(r):
            r['score'] = -1
            continue
        r['score'] = (source_score(r['name']) + c + major_score(r)
                      + complete_score(r) + fresh_score(r, now))

    qualified = [r for r in checked if r['score'] >= 0]
    qualified.sort(key=lambda x: -x['score'])
    deduped = dedupe_similar(qualified)
    picked, cat_cnt = pick_diverse(deduped)
    picked = ensure_second_source(picked, deduped)   # v4：真双源保底

    out = []
    for r in picked:
        slug = hashlib.md5(r['link'].encode('utf-8')).hexdigest()[:10]
        out.append({
            'id': 'f' + slug,
            'cat': r['cat'],
            't': r['title'],
            's': r['summary'][:160] if r['summary'] else r['title'],
            'tags': tags_of(r['title'] + ' ' + r['summary'], r['cat']),
            'url': r['link'],
            'src': r['name'],   # v4：网页端据此显式标注来源（卫星社必标）
            'chk': r['chk']
        })
        health[r['name']]['included'] += 1

    scores = [r['score'] for r in picked]
    bj_tz = timezone(timedelta(hours=8))
    payload = {
        '_meta': {
            'generatedAt': datetime.now(bj_tz).strftime('%Y-%m-%d %H:%M:%S'),
            'timezone': 'Asia/Shanghai',
            'sources': [n for n, _ in all_sources],
            'sourceHealth': health,   # v4：每源抓取/时效通过/原链通过/入库数量，失效可见
            'fetched': len(raw),
            'droppedNoTime': dropped_no_time,
            'droppedOld': dropped_old,
            'linkChecked': len(checked),
            'qualified': len(qualified),
            'afterDedupe': len(deduped),
            'included': len(out),
            'scoreMax': max(scores) if scores else 0,
            'scoreMin': min(scores) if scores else 0,
            'categories': len(cat_cnt),
            'filter': '通用高质量 v4：来源25+多源交叉25+重大性25+完整15+时效10；仅近24小时且必须有发布时间；2-gram+稀有专名去重；会议宣传稿剔除；每类最多6条；卫星社 HTML 首页源已接入并标注来源',
            'note': '原链不可访问的条目已剔除；标题与摘要原文照录，未改写。'
        },
        'news': out
    }
    with open(OUTPUT, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print('完成：抓取 %d → 原链通过 %d → 合格 %d → 去重后 %d → 入库 %d，覆盖 %d 类，分数 %d-%d'
          % (len(raw), len(checked), len(qualified), len(deduped), len(out), len(cat_cnt),
             payload['_meta']['scoreMin'], payload['_meta']['scoreMax']))
    print('  无时间丢弃 %d，超24小时丢弃 %d -> %s' % (dropped_no_time, dropped_old, OUTPUT))


if __name__ == '__main__':
    main()
