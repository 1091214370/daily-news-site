# -*- coding: utf-8 -*-
"""每日前沿快讯 · 最小闭环站点
配置数据来源/推送渠道/模型 → 采集 → AI筛选摘要 → 推送 → 运行记录
仅标准库，无需 pip。启动: python app.py 然后浏览器开 http://127.0.0.1:8890
"""
import json, os, re, ssl, threading, time, urllib.request, urllib.parse, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

ROOT = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(ROOT, "config.json")
RUNS_PATH = os.path.join(ROOT, "runs.jsonl")
PORT = 8890
# 默认启用证书校验；个别证书链不完整的国内站点再回退关闭校验
ctx = ssl.create_default_context()
_ctx_noverify = ssl.create_default_context(); _ctx_noverify.check_hostname = False; _ctx_noverify.verify_mode = ssl.CERT_NONE

def _open(opener, req, timeout, verify=True):
    try:
        return _open(opener, req, timeout=timeout)
    except Exception:
        return opener.open(req, timeout=timeout, context=_ctx_noverify)

def log(*a): print(f"[{time.strftime('%H:%M:%S')}]", *a, flush=True)

def load_config():
    return json.load(open(CONFIG_PATH, encoding="utf-8"))

def save_config(cfg):
    json.dump(cfg, open(CONFIG_PATH, "w", encoding="utf-8"), ensure_ascii=False, indent=2)

def http_get(url, proxy=None, timeout=25):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/126 Safari/537.36"})
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({"http": proxy, "https": proxy}) if proxy else urllib.request.ProxyHandler({}))
    return _open(opener, req, timeout=timeout).read().decode("utf-8", "replace")

# ---------- 采集 ----------
def fetch_aibot(cfg):
    """ai-bot.cn 每日AI新闻聚合（AI前沿主源）"""
    items = []
    try:
        html = http_get("https://ai-bot.cn/daily-ai-news/", cfg.get("proxy"))
        for m in re.finditer(r'<a[^>]+href="(https?://[^"]+)"[^>]*>([^<]{10,80})</a>', html):
            url, title = m.group(1), m.group(2).strip()
            if any(k in title for k in ("AI", "大模型", "智能", "模型", "OpenAI", "DeepSeek", "Agent", "GPT")):
                items.append({"topic": "AI前沿", "title": title, "url": url, "source": "ai-bot.cn"})
        log(f"ai-bot.cn 采集 {len(items)} 条")
    except Exception as e:
        log("ai-bot.cn 失败:", e)
    return items[:15]

def bing_search(query, proxy=None, n=5):
    """Bing HTML 搜索（无需key），返回 [{title,url}]"""
    items = []
    try:
        url = "https://www.bing.com/search?q=" + urllib.parse.quote(query) + "&setlang=zh-hans&count=10"
        html = http_get(url, proxy)
        for m in re.finditer(r'<h2[^>]*>\s*<a[^>]+href="(https?://[^"]+)"[^>]*>(.*?)</a>', html, re.S):
            href, title = m.group(1), re.sub(r"<[^>]+>", "", m.group(2)).strip()
            if title and "bing.com" not in href:
                items.append({"title": title, "url": href})
    except Exception as e:
        log(f"搜索失败[{query[:20]}]:", e)
    return items[:n]

def collect(cfg):
    items = fetch_aibot(cfg)
    proxy = cfg.get("proxy")
    for topic in cfg["topics"]:
        name = topic["name"]
        for q in topic.get("queries", [])[:2]:
            for it in bing_search(q, proxy, 4):
                it["topic"], it["source"] = name, "必应搜索"
                items.append(it)
        for acc in topic.get("wechat_accounts", []):
            for it in bing_search(f"{acc} 公众号 site:mp.weixin.qq.com", proxy, 2):
                it["topic"], it["source"] = name, f"公众号·{acc}"
                items.append(it)
    # 去重
    seen, out = set(), []
    for it in items:
        k = it["url"].split("?")[0]
        if k not in seen:
            seen.add(k); out.append(it)
    log(f"采集合计 {len(out)} 条（去重后）")
    return out

# ---------- 模型 ----------
def summarize(cfg, items):
    mc = cfg["model"]
    today = datetime.date.today().strftime("%m月%d日")
    listing = "\n".join(f"- [{it['topic']}] {it['title']}（{it['source']}）{it['url']}" for it in items[:60])
    prompt = f"""你是资讯编辑。从以下候选文章中，按三个板块（AI前沿、能源行业产品、数字孪生产品）各精选4-6条最有价值的（优先新产品/新技术/新政策/新模型/新融资，剔除营销号和标题党），输出中文快讯，格式严格如下：

每日前沿快讯（{today}）

【板块名】
1. 标题 — 来源名
   一句话摘要（40字内）
   链接

结尾一句简评。最后一行脚注「—— 关键词：1」。标题前不加任何emoji或前缀字符。不要多余的话，禁止编造链接。

候选文章：
{listing}"""
    body = json.dumps({
        "model": mc["model"],
        "messages": [{"role": "user", "content": prompt}],
        "temperature": mc.get("temperature", 0.3),
    }).encode("utf-8")
    req = urllib.request.Request(
        mc["base_url"].rstrip("/") + "/chat/completions",
        data=body,
        headers={"Content-Type": "application/json", "Authorization": "Bearer " + mc["api_key"]},
    )
    proxy = cfg.get("proxy")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({"http": proxy, "https": proxy}) if proxy else urllib.request.ProxyHandler({}))
    resp = json.loads(_open(opener, req, timeout=120).read().decode("utf-8"))
    return resp["choices"][0]["message"]["content"].strip()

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
                r = json.loads(_open(urllib.request.build_opener(), req, timeout=20).read().decode("utf-8"))
                results.append({"channel": ch["name"], "ok": bool(r.get("success")), "detail": str(r)[:120]})
        except Exception as e:
            results.append({"channel": ch["name"], "ok": False, "detail": str(e)[:120]})
    return results

# ---------- 运行 ----------
run_lock = threading.Lock()

def record(run):
    with open(RUNS_PATH, "a", encoding="utf-8") as f:
        f.write(json.dumps(run, ensure_ascii=False) + "\n")

def do_run(trigger="手动"):
    if not run_lock.acquire(blocking=False):
        return {"ok": False, "error": "已有任务在运行中"}
    run = {"time": datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S"), "trigger": trigger, "ok": False}
    try:
        cfg = load_config()
        items = collect(cfg)
        run["collected"] = len(items)
        if not items:
            run["error"] = "采集为空"
            return run
        digest = summarize(cfg, items)
        run["digest_len"] = len(digest)
        run["push"] = push(cfg, digest)
        run["ok"] = any(r.get("ok") for r in run["push"]) if run["push"] else False
        run["preview"] = digest[:500]
        log("运行完成:", run["ok"])
        return run
    except Exception as e:
        run["error"] = repr(e)[:300]
        log("运行失败:", e)
        return run
    finally:
        record(run)
        run_lock.release()

def scheduler():
    while True:
        try:
            cfg = load_config()
            t = cfg.get("schedule_time", "10:30")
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
        if self.path == "/" or self.path.startswith("/index"):
            self._send(open(INDEX, "rb").read(), ctype="text/html; charset=utf-8")
        elif self.path == "/api/config":
            self._send(load_config())
        elif self.path == "/api/runs":
            runs = []
            if os.path.exists(RUNS_PATH):
                for line in open(RUNS_PATH, encoding="utf-8").readlines()[-30:]:
                    try: runs.append(json.loads(line))
                    except Exception: pass
            self._send(list(reversed(runs)))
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
            self._send({"ok": True, "msg": "已触发，稍后刷新运行记录查看结果"})
        else:
            self._send({"error": "not found"}, 404)

if __name__ == "__main__":
    threading.Thread(target=scheduler, daemon=True).start()
    log(f"站点启动: http://127.0.0.1:{PORT}")
    ThreadingHTTPServer(("127.0.0.1", PORT), H).serve_forever()
