# -*- coding: utf-8 -*-
"""
每日资讯 · 公开 RSS 抓取脚本
零依赖：只用 Python 标准库，不需要 pip install。
产物：news.json（字段与网页「数据源地址」完全对应：id / cat / t / s / tags / url / chk）

硬规则：
1. 只收录原链接可访问（HTTP 200）的条目，失效条目不入库 —— 针对"点进去打不开"的问题。
2. 标题、摘要原样取自来源，不改写、不编造、不补造时间。
3. 每条标注来源与校验时间；去重；只取近 2 天。
4. 分类与标签只用固定的名词词表，避免非名词混入。
"""
import json, re, html, hashlib, os, urllib.request, urllib.error
import xml.etree.ElementTree as ET
from datetime import datetime, timezone, timedelta
from email.utils import parsedate_to_datetime
from concurrent.futures import ThreadPoolExecutor, as_completed

BASE = os.path.dirname(os.path.abspath(__file__))
SOURCES = os.path.join(BASE, "sources.txt")
OUTPUT = os.path.join(BASE, "news.json")
MAX_ITEMS = 60
MAX_AGE_DAYS = 2
UA = "Mozilla/5.0 (compatible; DailyNewsBot/1.0; +https://github.com)"
TIMEOUT = 10

CATS = ['国际政治','经济金融','科技','能源','气候环境','公共卫生','教育','社会民生','文化','体育','安全防务','灾害事故','法律政策','交通','农业食品','城市发展']

# 每个类别的名词词表：既用于分类，也用于从标题中抽取名词标签
KW = {
 '国际政治': ['峰会','外交','会谈', 'summit','diplomacy','talks','president','minister','parliament','election','sanctions','treaty','联合国','国际','总统','首相','选举','制裁','外交部'],
 '经济金融': ['利率','通胀','关税','贸易','市场','基金','股市','央行','GDP', 'rate','inflation','tariff','trade','market','economy','bank','stocks','investment','中央银行的'],
 '科技': ['人工智能','芯片','模型','算法','半导体','数据','软件','机器人','quantum', 'AI','chip','technology','software','data','model','robot','semiconductor','量子'],
 '能源': ['石油','天然气','电力','核能','光伏','风电','储能','油价', 'oil','gas','energy','power','nuclear','solar','wind','battery'],
 '气候环境': ['气候','环境','碳排放','污染','极端天气','冰川', 'climate','environment','carbon','emissions','pollution','wildfire','drought'],
 '公共卫生': ['疫情','疫苗','医院','疾病','医疗','健康', 'health','vaccine','hospital','disease','medical','WHO','流感'],
 '教育': ['教育','高校','大学','招生','考试','课程','学生', 'education','university','school','student','exam','research'],
 '社会民生': ['住房','物价','工资','社保','养老','就业','民生', 'housing','wages','social','welfare','jobs','cost of living'],
 '文化': ['文化','电影','博物馆','艺术','文学','音乐','展览', 'culture','film','museum','art','music','festival'],
 '体育': ['体育','赛事','球队','奥运','联赛','比赛', 'sport','Olympic','league','match','team','football'],
 '安全防务': ['军事','国防','导弹','冲突','停火','战争','军演', 'military','defense','missile','conflict','ceasefire','war','troops','security'],
 '灾害事故': ['地震','洪水','台风','火灾','事故','灾害','暴雨', 'earthquake','flood','typhoon','fire','accident','disaster','storm'],
 '法律政策': ['法律','法案','法规','监管','政策','法院','判决', 'law','bill','regulation','policy','court','ruling','justice'],
 '交通': ['高铁','航空','航班','铁路','公路','港口','地铁', 'flight','airport','rail','port','metro','shipping','transport'],
 '农业食品': ['农业','粮食','食品','农产品','种植', 'agriculture','grain','food','farm','crop'],
 '城市发展': ['城市','都市圈','规划','智慧社区','市政', 'city','urban','planning','municipal']
}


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


def classify(text):
    low = text.lower()
    best, best_n = None, 0
    for cat, words in KW.items():
        n = sum(1 for w in words if w.lower() in low)
        if n > best_n:
            best, best_n = cat, n
    return best or '国际政治'


def tags_of(text, cat):
    low = text.lower()
    found = [w for w in KW.get(cat, []) if w.lower() in low and len(w) >= 2]
    return found[:4] if found else [cat]


def main():
    now = datetime.now(timezone.utc)
    cutoff = now - timedelta(days=MAX_AGE_DAYS)
    raw = []
    seen = set()
    for name, url in read_sources():
        for title, link, summary, published in parse_feed(name, url):
            if not title or not link:
                continue
            key = link.split('?')[0].rstrip('/')
            if key in seen:
                continue
            seen.add(key)
            dt = parse_time(published)
            if dt and dt < cutoff:
                continue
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
            r['chk'] = note + ' · 来源 ' + r['name'] + ' · 校验 ' + datetime.now().strftime('%Y-%m-%d %H:%M')
            checked.append(r)

    # 按发布时间倒序取最新的；无日期的排最后
    checked.sort(key=lambda x: x['dt'] or datetime.min.replace(tzinfo=timezone.utc), reverse=True)
    checked = checked[:MAX_ITEMS]
    out = []
    for r in checked:
        text = r['title'] + ' ' + r['summary']
        cat = classify(text)
        slug = hashlib.md5(r['link'].encode('utf-8')).hexdigest()[:10]
        out.append({
            'id': 'f' + slug,
            'cat': cat,
            't': r['title'],
            's': r['summary'][:160] if r['summary'] else r['title'],
            'tags': tags_of(text, cat),
            'url': r['link'],
            'chk': r['chk']
        })

    payload = {
        '_meta': {
            'generatedAt': datetime.now().strftime('%Y-%m-%d %H:%M:%S'),
            'timezone': 'Asia/Shanghai',
            'sources': [n for n, _ in read_sources()],
            'fetched': len(raw),
            'linkChecked': len(checked),
            'included': len(out),
            'note': '原链不可访问的条目已剔除；标题与摘要原文照录，未改写。'
        },
        'news': out
    }
    with open(OUTPUT, 'w', encoding='utf-8') as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)
    print('完成：抓取 %d 条，原链校验通过 %d 条，写入 %d 条 -> %s' % (len(raw), len(checked), len(out), OUTPUT))


if __name__ == '__main__':
    main()
