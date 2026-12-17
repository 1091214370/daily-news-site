# -*- coding: utf-8 -*-
"""每日前沿快讯 · 最小闭环站点
配置数据来源/推送渠道/模型 → 采集 → AI筛选摘要 → 推送 → 运行记录
仅标准库，无需 pip。启动: python app.py 然后浏览器开 http://127.0.0.1:8890
"""
import json, os, re, ssl, sqlite3, threading, time, urllib.request, urllib.parse, urllib.error, datetime, gzip, zlib, http.cookiejar
import html as htmllib
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(ROOT, "config.json")
RUNS_PATH = os.path.join(ROOT, "runs.jsonl")
DB_PATH = os.path.join(ROOT, "data.db")
PORT = 8890
# 默认启用证书校验；个别证书链不完整的国内站点再回退关闭校验
ctx = ssl.create_default_context()
_ctx_noverify = ssl.create_default_context(); _ctx_noverify.check_hostname = False; _ctx_noverify.verify_mode = ssl.CERT_NONE

def _build_opener(proxy=None, verify=True):
    handlers = [urllib.request.ProxyHandler({"http": proxy, "https": proxy} if proxy else {})]
    handlers.append(urllib.request.HTTPSHandler(context=ctx if verify else _ctx_noverify))
    return urllib.request.build_opener(*handlers)

def _is_ssl_error(e):
    if isinstance(e, ssl.SSLError):
        return True
    if isinstance(e, urllib.error.URLError) and isinstance(getattr(e, "reason", None), ssl.SSLError):
        return True
    return False

def _open(opener, req, timeout, proxy=None):
    try:
        return opener.open(req, timeout=timeout)
    except Exception as e:
        if not _is_ssl_error(e):
            raise
        return _build_opener(proxy, verify=False).open(req, timeout=timeout)

def log(*a): print(f"[{time.strftime('%H:%M:%S')}]", *a, flush=True)

def load_config():
    return json.load(open(CONFIG_PATH, encoding="utf-8"))

def save_config(cfg):
    json.dump(cfg, open(CONFIG_PATH, "w", encoding="utf-8"), ensure_ascii=False, indent=2)

# ---------- 本地数据库（SQLite，记录每日拉取数据与推送记录） ----------
def db_conn():
    conn = sqlite3.connect(DB_PATH, timeout=10)
    conn.row_factory = sqlite3.Row
    return conn

def init_db():
    with db_conn() as c:
        c.executescript("""
        CREATE TABLE IF NOT EXISTS runs (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            date TEXT NOT NULL,
            time TEXT,
            trigger TEXT,
            ok INTEGER DEFAULT 0,
            collected INTEGER,
            digest_len INTEGER,
            digest TEXT,
            error TEXT
        );
        CREATE TABLE IF NOT EXISTS items (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id INTEGER,
            date TEXT NOT NULL,
            topic TEXT,
            title TEXT,
            url TEXT,
            source TEXT
        );
        CREATE TABLE IF NOT EXISTS pushes (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            run_id INTEGER,
            date TEXT NOT NULL,
            time TEXT,
            channel TEXT,
            ok INTEGER DEFAULT 0,
            detail TEXT,
            content TEXT
        );
        CREATE TABLE IF NOT EXISTS wechat_accounts (
            account TEXT PRIMARY KEY,
            biz TEXT,
            nickname TEXT,
            updated TEXT
        );
        CREATE INDEX IF NOT EXISTS idx_items_date ON items(date);
        CREATE INDEX IF NOT EXISTS idx_items_run ON items(run_id);
        CREATE INDEX IF NOT EXISTS idx_pushes_date ON pushes(date);
        CREATE INDEX IF NOT EXISTS idx_runs_date ON runs(date);
        """)
        # 兼容旧版 runs.jsonl：库为空时迁移一次历史运行记录
        if os.path.exists(RUNS_PATH) and c.execute("SELECT COUNT(*) FROM runs").fetchone()[0] == 0:
            for line in open(RUNS_PATH, encoding="utf-8"):
                try:
                    r = json.loads(line)
                    date = (r.get("time") or "")[:10]
                    cur = c.execute(
                        "INSERT INTO runs(date,time,trigger,ok,collected,digest_len,digest,error) VALUES(?,?,?,?,?,?,?,?)",
                        (date, r.get("time"), r.get("trigger"), 1 if r.get("ok") else 0,
                         r.get("collected"), r.get("digest_len"), None, r.get("error")))
                    for p in (r.get("push") or []):
                        c.execute("INSERT INTO pushes(run_id,date,time,channel,ok,detail,content) VALUES(?,?,?,?,?,?,?)",
                                  (cur.lastrowid, date, r.get("time"), p.get("channel"), 1 if p.get("ok") else 0, p.get("detail"), r.get("preview")))
                except Exception:
                    pass

def save_run_db(run):
    date = (run.get("time") or "")[:10]
    with db_conn() as c:
        cur = c.execute(
            "INSERT INTO runs(date,time,trigger,ok,collected,digest_len,digest,error) VALUES(?,?,?,?,?,?,?,?)",
            (date, run.get("time"), run.get("trigger"), 1 if run.get("ok") else 0,
             run.get("collected"), run.get("digest_len"), run.get("digest"), run.get("error")))
        run_id = cur.lastrowid
        items = run.get("_items") or []
        c.executemany(
            "INSERT INTO items(run_id,date,topic,title,url,source) VALUES(?,?,?,?,?,?)",
            [(run_id, date, it.get("topic"), it.get("title"), it.get("url"), it.get("source")) for it in items])
        for p in (run.get("push") or []):
            c.execute("INSERT INTO pushes(run_id,date,time,channel,ok,detail,content) VALUES(?,?,?,?,?,?,?)",
                      (run_id, date, run.get("time"), p.get("channel"), 1 if p.get("ok") else 0,
                       p.get("detail"), run.get("digest")))
        return run_id

def query_history_dates():
    with db_conn() as c:
        rows = c.execute("""
            SELECT r.date AS date,
                   COUNT(*) AS runs,
                   SUM(CASE WHEN r.ok=1 THEN 1 ELSE 0 END) AS ok_runs,
                   MAX(r.time) AS last_time,
                   (SELECT COUNT(*) FROM items i WHERE i.date = r.date) AS items,
                   (SELECT COUNT(*) FROM pushes p WHERE p.date = r.date) AS pushes
            FROM runs r GROUP BY r.date ORDER BY r.date DESC LIMIT 90
        """).fetchall()
        return [dict(r) for r in rows]

def query_history_detail(date, topic=None, keyword=None):
    with db_conn() as c:
        runs = [dict(r) for r in c.execute(
            "SELECT id,date,time,trigger,ok,collected,digest_len,digest,error FROM runs WHERE date=? ORDER BY id DESC", (date,)).fetchall()]
        sql, args = "SELECT id,run_id,date,topic,title,url,source FROM items WHERE date=?", [date]
        if topic:
            sql += " AND topic=?"; args.append(topic)
        if keyword:
            sql += " AND (title LIKE ? OR source LIKE ?)"; args += [f"%{keyword}%", f"%{keyword}%"]
        items = [dict(r) for r in c.execute(sql + " ORDER BY id DESC LIMIT 500", args).fetchall()]
        pushes = [dict(r) for r in c.execute(
            "SELECT id,run_id,date,time,channel,ok,detail,content FROM pushes WHERE date=? ORDER BY id DESC", (date,)).fetchall()]
        topics = [r[0] for r in c.execute("SELECT DISTINCT topic FROM items WHERE date=? AND topic IS NOT NULL ORDER BY topic", (date,)).fetchall()]
        return {"date": date, "runs": runs, "items": items, "pushes": pushes, "topics": topics}

def query_recent_runs(limit=30):
    with db_conn() as c:
        runs = [dict(r) for r in c.execute(
            "SELECT id,date,time,trigger,ok,collected,digest_len,digest,error FROM runs ORDER BY id DESC LIMIT ?", (limit,)).fetchall()]
        for r in runs:
            ps = c.execute("SELECT channel,ok,detail FROM pushes WHERE run_id=? ORDER BY id", (r["id"],)).fetchall()
            r["push"] = [{"channel": p["channel"], "ok": bool(p["ok"]), "detail": p["detail"]} for p in ps]
            r["preview"] = (r.get("digest") or "")[:500]
        return runs

_UA = "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0 Safari/537.36"

def _decode_body(resp):
    raw = resp.read()
    enc = (resp.headers.get("Content-Encoding") or "").lower()
    if "gzip" in enc:
        try: raw = gzip.decompress(raw)
        except Exception: pass
    elif "deflate" in enc:
        try: raw = zlib.decompress(raw)
        except Exception: pass
    return raw

def _decode_bytes(raw, headers=None):
    """按响应头/HTML meta 声明编码解码，未声明时依次尝试 utf-8、gb18030"""
    ctype = ""
    if headers is not None:
        try:
            ctype = headers.get("Content-Type") or ""
        except Exception:
            ctype = ""
    m = re.search(r'charset=([\w\-]+)', ctype, re.I)
    enc = m.group(1) if m else None
    if not enc:
        head = raw[:4096].decode("latin-1", "ignore")
        mm = re.search(r'charset=["\']?([\w\-]+)', head, re.I)
        if mm:
            enc = mm.group(1)
    tried = []
    for e in ([enc] if enc else []) + ["utf-8", "gb18030"]:
        if not e or e.lower() in tried:
            continue
        tried.append(e.lower())
        try:
            return raw.decode(e)
        except Exception:
            continue
    return raw.decode("utf-8", "replace")

def http_get(url, proxy=None, timeout=25):
    req = urllib.request.Request(url, headers={
        "User-Agent": _UA,
        "Accept-Language": "zh-CN,zh;q=0.9",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Accept-Encoding": "gzip, deflate",
    })
    opener = _build_opener(proxy)
    resp = _open(opener, req, timeout=timeout, proxy=proxy)
    return _decode_bytes(_decode_body(resp), resp.headers)

# ---------- 百度搜索（带 Cookie 会话，避免触发安全验证） ----------
_baidu_lock = threading.Lock()
_baidu_state = {"opener": None, "proxy": None, "last": 0.0}

def _baidu_bootstrap(proxy=None):
    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({"http": proxy, "https": proxy} if proxy else {}),
        urllib.request.HTTPCookieProcessor(cj),
        urllib.request.HTTPSHandler(context=_ctx_noverify),
    )
    try:
        req = urllib.request.Request("https://www.baidu.com/", headers={"User-Agent": _UA, "Accept-Language": "zh-CN,zh;q=0.9"})
        opener.open(req, timeout=15).read(4096)
    except Exception as e:
        log("百度会话初始化失败:", e)
    _baidu_state.update({"opener": opener, "proxy": proxy, "last": 0.0})

def _baidu_fetch(query, proxy=None, fresh_hours=None):
    with _baidu_lock:
        if _baidu_state["opener"] is None or _baidu_state["proxy"] != proxy:
            _baidu_bootstrap(proxy)
        extra = ""
        if fresh_hours:
            now = int(time.time())
            start = now - int(fresh_hours * 3600)
            gpc = f"stf={start},{now}|stft={start},{now}"
            extra = "&gpc=" + urllib.parse.quote(gpc, safe="")
        for attempt in range(2):
            wait = 1.2 - (time.time() - _baidu_state["last"])
            if wait > 0:
                time.sleep(wait)
            url = "https://www.baidu.com/s?ie=utf-8&wd=" + urllib.parse.quote(query) + extra
            req = urllib.request.Request(url, headers={
                "User-Agent": _UA,
                "Accept-Language": "zh-CN,zh;q=0.9",
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Encoding": "gzip, deflate",
                "Referer": "https://www.baidu.com/",
            })
            try:
                resp = _open(_baidu_state["opener"], req, timeout=20, proxy=proxy)
                html = _decode_body(resp).decode("utf-8", "replace")
            except Exception as e:
                log(f"百度搜索请求失败[{query[:20]}]:", e)
                html = ""
            _baidu_state["last"] = time.time()
            if html and "c-container" in html and "安全验证" not in html:
                return html
            # 触发安全验证/会话失效：重建会话，稍等后重试一次
            if attempt == 0:
                _baidu_bootstrap(proxy)
                time.sleep(2)
        if html:
            log(f"百度触发安全验证[{query[:20]}]，本次跳过")
        return ""

def _parse_baidu_results(html, n=10):
    out = []
    parts = re.split(r'(?=<div[^>]*class="result[^"]*c-container)', html or "")
    for seg in parts[1:]:
        seg = seg[:6000]
        h3 = re.search(r'<h3[^>]*>(.*?)</h3>', seg, re.S)
        title = re.sub(r"<[^>]+>", "", htmllib.unescape(h3.group(1))).strip() if h3 else ""
        mu = re.search(r'\bmu="(https?://[^"]+)"', seg)
        url = htmllib.unescape(mu.group(1)) if mu else ""
        if not url:
            a = re.search(r'<h3[^>]*>.*?<a[^>]+href="(https?://[^"]+)"', seg, re.S)
            url = htmllib.unescape(a.group(1)) if a else ""
        if title and url:
            out.append({"title": title, "url": url})
        if len(out) >= n:
            break
    return out

_NOISE_DOMAINS = (
    "baike.baidu.com", "zhidao.baidu.com", "b2b.baidu.com", "wenku.baidu.com",
    "tieba.baidu.com", "jingyan.baidu.com", "recommend_list.baidu.com",
    "baidu.com/link?", "www.so.com/link",
)

def _parse_fresh_date(text, now=None):
    """从搜索结果摘要中解析发布时间，返回 datetime；无法解析返回 None"""
    now = now or datetime.datetime.now()
    if not text:
        return None
    if "刚刚" in text:
        return now
    m = re.search(r'(\d+)\s*分钟前', text)
    if m:
        return now - datetime.timedelta(minutes=int(m.group(1)))
    m = re.search(r'(\d+)\s*小时前', text)
    if m:
        return now - datetime.timedelta(hours=int(m.group(1)))
    m = re.search(r'(\d{4})年(\d{1,2})月(\d{1,2})日', text) or re.search(r'(\d{4})-(\d{1,2})-(\d{1,2})', text)
    if m:
        try:
            # 日期粒度：按当天结束时间算，避免把昨天的资讯误判为过期
            return datetime.datetime(int(m.group(1)), int(m.group(2)), int(m.group(3)), 23, 59, 59)
        except Exception:
            return None
    return None

def _is_fresh(dt, fresh_hours=24):
    if not dt:
        return False
    return dt >= datetime.datetime.now() - datetime.timedelta(hours=fresh_hours)

def _so_search_fresh(query, proxy=None, n=5, fresh_hours=24):
    """360搜索兜底：解析结果摘要中的发布时间，只保留近 fresh_hours 小时内的结果"""
    try:
        html = http_get("https://www.so.com/s?q=" + urllib.parse.quote(query), proxy)
    except Exception as e:
        log("360搜索失败:", e)
        return []
    out = []
    for m in re.finditer(r'<li class="res-list[^"]*"[^>]*>.*?(?=<li class="res-list|<div id="page"|$)', html, re.S):
        b = m.group(0)
        a = re.search(r'<h3[^>]*class="res-title[^"]*"[^>]*>\s*<a[^>]+href="([^"]+)"[^>]*>(.*?)</a>', b, re.S)
        if not a:
            continue
        mu = re.search(r'data-mdurl="([^"]+)"', b)
        url = htmllib.unescape(mu.group(1)) if mu else ""
        if not url.startswith("http") or "so.com" in url:
            continue
        title = re.sub(r"<[^>]+>", "", htmllib.unescape(a.group(2))).strip()
        desc = re.search(r'<p class="res-desc">(.*?)</p>', b, re.S)
        ds = re.sub(r"<[^>]+>", " ", htmllib.unescape(desc.group(1))).strip() if desc else ""
        if not _is_fresh(_parse_fresh_date(ds), fresh_hours):
            continue
        if title:
            out.append({"title": title, "url": url})
        if len(out) >= n:
            break
    return out

def web_search(query, proxy=None, n=5, fresh_hours=24):
    """网页搜索（仅近 fresh_hours 小时）：百度（带时间过滤）优先，不足时 360 搜索按发布时间补充"""
    html = _baidu_fetch(query, proxy, fresh_hours=fresh_hours)
    out = []
    if html:
        for it in _parse_baidu_results(html, 20):
            u = it["url"]
            if any(d in u for d in _NOISE_DOMAINS):
                continue
            if not u.startswith("http"):
                continue
            it["source"] = "百度搜索"
            out.append(it)
            if len(out) >= n:
                break
    if len(out) < n:
        extra = _so_search_fresh(query, proxy, n - len(out), fresh_hours)
        if extra:
            log(f"360搜索补充 {len(extra)} 条（近{fresh_hours}小时）[{query[:16]}]")
            for it in extra:
                it["source"] = "360搜索"
            out.extend(extra)
    if not out:
        log(f"搜索无近{fresh_hours}小时结果[{query[:20]}]")
    return out[:n]

# ---------- 微信公众号文章 ----------
def _norm_name(s):
    return re.sub(r"\s+", "", s or "").lower()

def _name_match(a, b):
    na, nb = _norm_name(a), _norm_name(b)
    if not na or not nb:
        return False
    return na == nb or na in nb or nb in na

def get_wechat_biz(account):
    try:
        with db_conn() as c:
            row = c.execute("SELECT biz FROM wechat_accounts WHERE account=?", (account,)).fetchone()
            return row["biz"] if row else None
    except Exception:
        return None

def save_wechat_biz(account, biz, nickname=""):
    try:
        with db_conn() as c:
            c.execute(
                "INSERT INTO wechat_accounts(account,biz,nickname,updated) VALUES(?,?,?,?) "
                "ON CONFLICT(account) DO UPDATE SET biz=excluded.biz, nickname=excluded.nickname, updated=excluded.updated",
                (account, biz, nickname, datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")))
    except Exception as e:
        log("保存公众号 biz 失败:", e)

def _biz_of(url):
    m = re.search(r'[?&]__biz=([^&#]+)', url)
    return m.group(1) if m else ""

def _wx_article_info(url, proxy=None):
    """抓取微信文章页，返回 (公众号昵称, 文章标题, 发布时间戳)，失败返回 (None, None, None)"""
    try:
        html = http_get(url, proxy, timeout=25)
        nick = ""
        for pat in (r'var nickname\s*=\s*htmlDecode\("([^"]*)"\)', r'var nickname\s*=\s*"([^"]*)"'):
            m = re.search(pat, html)
            if m:
                nick = htmllib.unescape(m.group(1)).strip()
                break
        ti = re.search(r'property="og:title"\s+content="([^"]*)"', html)
        title = htmllib.unescape(ti.group(1)).strip() if ti else ""
        ts = None
        mct = re.search(r'var ct\s*=\s*"(\d+)"', html)
        if mct:
            try:
                ts = int(mct.group(1))
            except Exception:
                ts = None
        return nick, title, ts
    except Exception as e:
        log("公众号文章校验失败:", e)
        return None, None, None

# ---------- 微信公众号 RSS 公开源（wechat2rss） ----------
_WX_FEED_LIST_URL = "https://wechat2rss.xlab.app/list/all.html"
_wx_feed_cache = {"ts": 0.0, "map": {}}

def _load_wechat_feeds(proxy=None, max_age=12 * 3600):
    now = time.time()
    if _wx_feed_cache["map"] and now - _wx_feed_cache["ts"] < max_age:
        return _wx_feed_cache["map"]
    try:
        html = http_get(_WX_FEED_LIST_URL, proxy, timeout=20)
        rows = re.findall(r'<a[^>]+href="(https://wechat2rss\.xlab\.app/feed/[0-9a-f]+\.xml)"[^>]*>(.*?)</a>', html, re.S)
        mp = {}
        for u, t in rows:
            name = htmllib.unescape(re.sub(r"<[^>]+>", "", t)).strip()
            if name:
                mp[name] = u
        if mp:
            _wx_feed_cache.update({"ts": now, "map": mp})
            log(f"wechat2rss 公开源加载 {len(mp)} 个公众号")
    except Exception as e:
        log("wechat2rss 列表加载失败:", e)
    return _wx_feed_cache["map"]

def _match_wechat_feed(account, feed_map):
    if account in feed_map:
        return feed_map[account]
    na = _norm_name(account)
    for name, url in feed_map.items():
        if _norm_name(name) == na:
            return url
    return None

def _parse_rss_items(xml, hours=24):
    cutoff = datetime.datetime.now() - datetime.timedelta(hours=hours)
    items = []
    for m in re.finditer(r"<item>(.*?)</item>", xml or "", re.S):
        b = m.group(1)
        def tag(name):
            mm = re.search(rf"<{name}[^>]*>(.*?)</{name}>", b, re.S)
            if not mm:
                return ""
            val = mm.group(1).strip()
            if val.startswith("<![CDATA[") and val.endswith("]]>"):
                val = val[9:-3]
            return htmllib.unescape(val).strip()
        title = re.sub(r"<[^>]+>", "", tag("title"))
        link = tag("link")
        pub = tag("pubDate")
        dt = None
        for fmt in ("%a, %d %b %Y %H:%M:%S %z", "%a, %d %b %Y %H:%M:%S %Z"):
            try:
                dt = datetime.datetime.strptime(pub, fmt)
                if dt.tzinfo:
                    dt = dt.astimezone().replace(tzinfo=None)
                break
            except Exception:
                pass
        if dt and dt < cutoff:
            continue
        if title and link:
            items.append({"title": title, "url": link, "ts": int(dt.timestamp()) if dt else 0})
    items.sort(key=lambda x: x["ts"], reverse=True)
    return items

def _wechat_baidu_fallback(account, proxy, n, hours=24):
    """百度搜索兜底：仅保留经文章页校验确实来自该公众号、且为近 hours 小时内发布的文章"""
    html = _baidu_fetch(f'site:mp.weixin.qq.com "{account}"', proxy, fresh_hours=hours)
    if not html:
        html = _baidu_fetch(f"site:mp.weixin.qq.com {account}", proxy, fresh_hours=hours)
    cands = []
    for it in _parse_baidu_results(html, 20):
        u = it["url"].split("#")[0]
        if "mp.weixin.qq.com/" not in u or not _biz_of(u):
            continue
        if any(c["url"] == u for c in cands):
            continue
        cands.append({"title": it["title"], "url": u})
    if not cands:
        return []
    out = []
    learned = get_wechat_biz(account)
    checked = 0
    cutoff = time.time() - hours * 3600
    for c in cands:
        if len(out) >= n or checked >= 2:
            break
        biz = _biz_of(c["url"])
        if learned and biz == learned:
            continue
        checked += 1
        nick, real_title, ts = _wx_article_info(c["url"], proxy)
        if nick is None:
            continue
        if _name_match(nick, account):
            if biz:
                save_wechat_biz(account, biz, nick)
            if ts and ts < cutoff:
                continue
            out.append({"title": real_title or c["title"], "url": c["url"], "source": f"公众号·{account}"})
    return out

def wechat_search(account, proxy=None, n=2, hours=24, baidu_fallback=True):
    """采集指定微信公众号近期文章（仅近 hours 小时）：优先 wechat2rss 公开 RSS，其次百度搜索+文章页校验"""
    feed = _match_wechat_feed(account, _load_wechat_feeds(proxy))
    if feed:
        try:
            xml = http_get(feed, proxy, timeout=25)
            items = _parse_rss_items(xml, hours)
            if items:
                out = [{"title": it["title"], "url": it["url"], "source": f"公众号·{account}"} for it in items[:n]]
                log(f"公众号[{account}] 采集 {len(out)} 条（wechat2rss）")
                return out
            log(f"公众号[{account}] 近 {hours} 小时无新文章（wechat2rss）")
            return []
        except Exception as e:
            log(f"公众号[{account}] wechat2rss 拉取失败:", e)
    if not baidu_fallback:
        log(f"公众号[{account}] 未收录于 wechat2rss 公开源，已跳过")
        return []
    out = _wechat_baidu_fallback(account, proxy, n, hours)
    if not out:
        log(f"公众号[{account}] 未收录于 wechat2rss 公开源，且未检索到该号近 {hours} 小时文章（跳过，避免采错）")
    return out

# ---------- 采集 ----------
def fetch_aibot(cfg):
    """ai-bot.cn 每日AI新闻聚合（AI前沿主源），仅保留今天/昨天的资讯（页面按日期分组）"""
    items = []
    try:
        html = http_get("https://ai-bot.cn/daily-ai-news/", cfg.get("proxy"))
        today = datetime.date.today()
        allowed = {today, today - datetime.timedelta(days=1)}
        parts = re.split(r'<div class="news-date">(.*?)</div>', html, flags=re.S)
        for i in range(1, len(parts) - 1, 2):
            dtext = re.sub(r"<[^>]+>", "", parts[i]).strip()
            m = re.match(r'(\d{1,2})月(\d{1,2})', dtext)
            if not m:
                continue
            try:
                d = datetime.date(today.year, int(m.group(1)), int(m.group(2)))
            except Exception:
                continue
            if d > today:
                try:
                    d = datetime.date(today.year - 1, d.month, d.day)
                except Exception:
                    continue
            if d not in allowed:
                continue
            for mm in re.finditer(r'<h2[^>]*>\s*<a[^>]+href="(https?://[^"]+)"[^>]*>(.*?)</a>', parts[i + 1], re.S):
                url = htmllib.unescape(mm.group(1))
                title = re.sub(r"<[^>]+>", "", htmllib.unescape(mm.group(2))).strip()
                if title:
                    items.append({"topic": "AI前沿", "title": title, "url": url, "source": "ai-bot.cn"})
        log(f"ai-bot.cn 采集 {len(items)} 条（近24小时）")
    except Exception as e:
        log("ai-bot.cn 失败:", e)
    return items[:30]

def _dedupe_key(url):
    if "mp.weixin.qq.com" in url:
        parts = []
        for k in ("__biz", "mid", "idx", "sn"):
            m = re.search(r'[?&]' + k + r'=([^&#]+)', url)
            if m:
                parts.append(k + "=" + m.group(1))
        if parts:
            return "wx:" + "|".join(parts)
    return url.split("?")[0]

def collect(cfg):
    items = fetch_aibot(cfg)
    proxy = cfg.get("proxy")
    fresh_hours = int(cfg.get("fresh_hours", 24) or 24)
    baidu_fallback = bool(cfg.get("wechat_baidu_fallback", False))
    for topic in cfg["topics"]:
        name = topic["name"]
        for q in topic.get("queries", [])[:2]:
            for it in web_search(q, proxy, 4, fresh_hours):
                it["topic"] = name
                it.setdefault("source", "网页搜索")
                items.append(it)
        for acc in topic.get("wechat_accounts", []):
            for it in wechat_search(acc, proxy, 2, fresh_hours, baidu_fallback):
                it["topic"] = name
                items.append(it)
    # 去重
    seen, out = set(), []
    for it in items:
        k = _dedupe_key(it["url"])
        if k not in seen:
            seen.add(k); out.append(it)
    log(f"采集合计 {len(out)} 条（近{fresh_hours}小时，去重后）")
    return out

# ---------- 文章正文抓取 ----------
def _html_to_text(html):
    """从 HTML 中提取可读正文文本"""
    if not html:
        return ""
    html = re.sub(r'<!--.*?-->', ' ', html, flags=re.S)
    html = re.sub(r'<(script|style|noscript|svg|iframe|template)[^>]*>.*?</\1>', ' ', html, flags=re.S | re.I)
    # 优先定位正文容器（微信文章 / 常见语义标签）
    m = re.search(r'<(?:div|section)[^>]*(?:id="js_content"|class="[^"]*(?:rich_media_content|article-content|article_content|post-content|content-body|entry-content)[^"]*")[^>]*>', html, re.I)
    if m:
        html = html[m.end():m.end() + 200000]
    else:
        m = re.search(r'<article[^>]*>(.*?)</article>', html, re.S | re.I)
        if m and len(m.group(1)) > 200:
            html = m.group(1)
        else:
            m = re.search(r'<body[^>]*>(.*?)</body>', html, re.S | re.I)
            if m:
                html = m.group(1)
    html = re.sub(r'</?(p|div|br|li|h[1-6]|tr|section|article|blockquote|pre)[^>]*>', '\n', html, flags=re.I)
    text = re.sub(r'<[^>]+>', ' ', html)
    text = htmllib.unescape(text)
    lines, out = [], []
    for ln in text.split('\n'):
        ln = re.sub(r'\s+', ' ', ln).strip()
        if len(ln) >= 6 and (not out or out[-1] != ln):
            out.append(ln)
    return "\n".join(out)

def fetch_article_text(url, proxy=None, max_chars=1500):
    """抓取文章页并提取正文（最多 max_chars 字），失败返回空串"""
    try:
        html = http_get(url, proxy, timeout=20)
        return _html_to_text(html)[:max_chars]
    except Exception as e:
        log(f"抓取正文失败[{str(url)[:50]}]:", str(e)[:100])
        return ""

# ---------- 模型 ----------
def _ask_model(cfg, prompt):
    mc = cfg["model"]
    proxy = cfg.get("proxy")
    payload = {
        "model": mc["model"],
        "messages": [{"role": "user", "content": prompt}],
        "temperature": mc.get("temperature", 0.3),
    }
    try:
        resp = _model_chat(mc, payload, proxy)
    except RuntimeError as e:
        # 部分模型（如 kimi k3.1-pro）只允许 temperature=1，参数不兼容时去掉 temperature 重试
        if "temperature" in str(e).lower():
            payload.pop("temperature", None)
            resp = _model_chat(mc, payload, proxy)
        else:
            raise
    return resp["choices"][0]["message"]["content"].strip()

def _model_chat(mc, payload, proxy=None):
    body = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        mc["base_url"].rstrip("/") + "/chat/completions",
        data=body,
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + mc["api_key"]},
    )
    opener = _build_opener(proxy)
    try:
        timeout = int(mc.get("timeout", 300) or 300)
        resp = _open(opener, req, timeout=timeout, proxy=proxy)
        return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            detail = e.read().decode("utf-8", "replace")
        except Exception:
            detail = ""
        raise RuntimeError(f"模型接口 HTTP {e.code}: {detail[:300]}")

def _selection_prompt(items, topics):
    lines = []
    for i, it in enumerate(items[:60]):
        lines.append(f"[{i}] [{it.get('topic','')}] {it.get('title','')}（{it.get('source','')}）")
    topics_str = "、".join(topics)
    return f"""你是资深资讯编辑。请从下列候选文章中，为每个板块精选 4-6 条最有价值的文章。
筛选标准：优先新产品、新技术、新政策、新模型、新融资、重要数据与行业趋势；剔除招聘、活动报名、广告营销号、标题党和与板块无关的内容。
板块列表：{topics_str}

只输出严格的 JSON（不要 markdown 代码块、不要任何解释），格式为：
{{"板块名": [候选编号, 候选编号]}}

候选文章：
""" + "\n".join(lines)

def _parse_selection(text, items, topics):
    sel = {}
    t = re.sub(r'^```(?:json)?\s*|\s*```$', '', (text or "").strip(), flags=re.M).strip()
    m = re.search(r'\{.*\}', t, re.S)
    if m:
        try:
            data = json.loads(m.group(0))
            if isinstance(data, dict):
                for name, arr in data.items():
                    if not isinstance(arr, list):
                        continue
                    idxs = []
                    for x in arr:
                        if isinstance(x, bool):
                            continue
                        if isinstance(x, int):
                            idxs.append(x)
                        elif isinstance(x, str) and x.strip().isdigit():
                            idxs.append(int(x.strip()))
                        elif isinstance(x, dict):
                            for k in ("i", "index", "id", "idx"):
                                if isinstance(x.get(k), int):
                                    idxs.append(x[k])
                                    break
                    sel[name] = [i for i in idxs if 0 <= i < len(items)]
        except Exception as e:
            log("候选筛选 JSON 解析失败:", str(e)[:100])
    for name in topics:
        got = sel.get(name) or []
        if not got:
            got = [i for i, it in enumerate(items[:60]) if it.get("topic") == name][:4]
        sel[name] = got[:6]
    return sel

def summarize(cfg, items):
    topics = [t["name"] for t in cfg.get("topics", []) if t.get("name")]
    if not topics:
        topics = sorted({it.get("topic") for it in items if it.get("topic")})
    today = datetime.date.today().strftime("%m月%d日")
    proxy = cfg.get("proxy")

    # 第一步：模型从候选标题中精选各板块文章
    try:
        sel_text = _ask_model(cfg, _selection_prompt(items, topics))
        sel = _parse_selection(sel_text, items, topics)
    except Exception as e:
        log("候选筛选失败，使用默认候选:", str(e)[:150])
        sel = {name: [i for i, it in enumerate(items[:60]) if it.get("topic") == name][:4] for name in topics}

    picked, seen = [], set()
    for name in topics:
        for idx in sel.get(name, []):
            if idx in seen:
                continue
            seen.add(idx)
            it = items[idx]
            picked.append({"topic": name, "title": it.get("title", ""), "source": it.get("source", ""), "url": it.get("url", ""), "content": ""})
    log(f"精选 {len(picked)} 篇，开始抓取正文")

    # 第二步：并发抓取精选文章正文，供模型写出有信息量的摘要
    if picked:
        with ThreadPoolExecutor(max_workers=4) as ex:
            texts = list(ex.map(lambda x: fetch_article_text(x["url"], proxy, 1500), picked))
        for it, txt in zip(picked, texts):
            it["content"] = txt
    ok_cnt = sum(1 for it in picked if it["content"])
    log(f"正文抓取成功 {ok_cnt}/{len(picked)} 篇")

    # 第三步：基于标题 + 正文节选生成快讯
    blocks = []
    for name in topics:
        group = [it for it in picked if it["topic"] == name]
        if not group:
            continue
        blocks.append(f"【{name}】")
        for j, it in enumerate(group, 1):
            content = it["content"] if it["content"] else "（正文抓取失败，请仅依据标题谨慎概括，不要编造细节）"
            blocks.append(
                f"{j}. 标题：{it['title']}\n"
                f"   来源：{it['source']}\n"
                f"   链接：{it['url']}\n"
                f"   正文节选：\n{content}\n"
            )
    material = "\n".join(blocks)
    prompt = f"""你是资深资讯编辑。请根据下面已精选文章的标题和正文节选，撰写一份中文每日快讯。

格式严格如下：
每日前沿快讯（{today}）

【板块名】
1. 标题 — 来源名
   摘要：2-3 句话，80-130 字，讲清楚"发生了什么、关键数据/技术要点/产品能力、影响或看点"，必须基于正文事实提炼，不要空泛复述标题，不要编造未出现的信息
   链接

要求：
- 每个板块保留上面给出的文章，板块顺序和文章顺序不变；标题前不加任何 emoji 或前缀字符
- 摘要要真正起到概括作用，信息密度高，避免"推出新模型""引发关注"这类空话；正文缺失时可依据标题谨慎概括
- 链接必须原样使用给出的链接，禁止编造或改写链接
- 全部文章写完后，结尾写一句对当天整体趋势的简评
- 最后一行固定为：—— 关键词：1
- 不要输出任何额外说明或 markdown 标记

精选文章及正文节选：
{material}"""
    return _ask_model(cfg, prompt)

# ---------- 推送 ----------
def push(cfg, text):
    results = []
    for ch in cfg["channels"]:
        if not ch.get("enabled", True):
            continue
        try:
            if ch["type"] == "dingtalk_flow":
                body = json.dumps({"key": text}, ensure_ascii=False).encode("utf-8")
                req = urllib.request.Request(ch["webhook"], data=body, headers={"Content-Type": "application/json; charset=utf-8"})
                proxy = cfg.get("proxy")
                r = json.loads(_open(_build_opener(proxy), req, timeout=20, proxy=proxy).read().decode("utf-8"))
                results.append({"channel": ch["name"], "ok": bool(r.get("success")), "detail": str(r)[:120]})
        except Exception as e:
            results.append({"channel": ch["name"], "ok": False, "detail": str(e)[:120]})
    return results

# ---------- 运行 ----------
run_lock = threading.Lock()

def record(run):
    with open(RUNS_PATH, "a", encoding="utf-8") as f:
        f.write(json.dumps({k: v for k, v in run.items() if not k.startswith("_")}, ensure_ascii=False) + "\n")
    try:
        save_run_db(run)
    except Exception as e:
        log("写入本地数据库失败:", e)

def do_run(trigger="手动"):
    if not run_lock.acquire(blocking=False):
        return {"ok": False, "error": "已有任务在运行中"}
    run = {"time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "trigger": trigger, "ok": False, "_items": []}
    try:
        cfg = load_config()
        items = collect(cfg)
        run["collected"] = len(items)
        run["_items"] = items
        if not items:
            run["error"] = "采集为空"
            return run
        digest = summarize(cfg, items)
        run["digest"] = digest
        run["digest_len"] = len(digest)
        run["push"] = push(cfg, digest)
        run["ok"] = any(r.get("ok") for r in run["push"]) if run["push"] else False
        run["preview"] = digest[:500]
        log("运行完成:", run["ok"])
        return run
    except Exception as e:
        run["error"] = (str(e) if not isinstance(e, Exception) or str(e) else repr(e))[:300]
        log("运行失败:", run["error"])
        return run
    finally:
        record(run)
        run_lock.release()

def _norm_schedule_time(value, default="10:30"):
    """把配置里的 HH:MM 规范成两位数格式（如 9:00 -> 09:00），避免与 strftime('%H:%M') 永远不相等"""
    try:
        parts = str(value or "").strip().split(":")
        h, m = int(parts[0]), int(parts[1])
        if 0 <= h <= 23 and 0 <= m <= 59:
            return f"{h:02d}:{m:02d}"
    except Exception:
        pass
    return default

def scheduler():
    while True:
        try:
            cfg = load_config()
            t = _norm_schedule_time(cfg.get("schedule_time", "10:30"))
            now = datetime.datetime.now().strftime("%H:%M")
            if now == t:
                log("定时触发", t)
                do_run("定时")
                time.sleep(61)
        except Exception:
            pass
        time.sleep(20)

# ---------- HTTP ----------
INDEX = os.path.join(ROOT, "index.html")

class H(BaseHTTPRequestHandler):
    def _send(self, data, code=200, ctype="application/json; charset=utf-8"):
        b = data if isinstance(data, bytes) else json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def log_message(self, *a): pass

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        path, qs = parsed.path, urllib.parse.parse_qs(parsed.query)
        q = lambda k, d="": (qs.get(k) or [d])[0]
        if path == "/" or path.startswith("/index"):
            self._send(open(INDEX, "rb").read(), ctype="text/html; charset=utf-8")
        elif path == "/api/config":
            self._send(load_config())
        elif path == "/api/status":
            self._send({"running": run_lock.locked()})
        elif path == "/api/runs":
            try:
                self._send(query_recent_runs(30))
            except Exception:
                runs = []
                if os.path.exists(RUNS_PATH):
                    for line in open(RUNS_PATH, encoding="utf-8").readlines()[-30:]:
                        try: runs.append(json.loads(line))
                        except Exception: pass
                self._send(list(reversed(runs)))
        elif path == "/api/history/dates":
            self._send(query_history_dates())
        elif path == "/api/history":
            date = q("date") or datetime.date.today().strftime("%Y-%m-%d")
            self._send(query_history_detail(date, q("topic") or None, q("q") or None))
        else:
            self._send({"error": "not found"}, 404)

    def do_POST(self):
        n = int(self.headers.get("Content-Length", 0))
        body = self.rfile.read(n).decode("utf-8") if n else "{}"
        if self.path == "/api/config":
            try:
                cfg = json.loads(body)
                save_config(cfg)
                self._send({"ok": True})
            except Exception as e:
                self._send({"ok": False, "error": str(e)}, 400)
        elif self.path == "/api/run":
            threading.Thread(target=do_run, kwargs={"trigger": "手动"}, daemon=True).start()
            self._send({"ok": True, "msg": "已触发运行，完成后会自动刷新历史记录"})
        else:
            self._send({"error": "not found"}, 404)

if __name__ == "__main__":
    init_db()
    threading.Thread(target=scheduler, daemon=True).start()
    log(f"站点启动: http://127.0.0.1:{PORT}")
    ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
