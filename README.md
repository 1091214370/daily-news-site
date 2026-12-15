# 每日前沿快讯（daily-news-site）

本地运行的每日前沿资讯聚合推送站点：**配置数据来源 / 推送渠道 / AI 模型 → 采集 → AI 筛选摘要 → 推送 → 运行记录**，最小闭环。

## 特点

- **零依赖**：仅用 Python 标准库，无需 pip install
- **三向可配**：数据来源（板块/搜索词/微信公众号/官网）、推送渠道（钉钉连接流 webhook）、AI 模型（任意 OpenAI 兼容接口：DeepSeek、阿里百炼、硅基流动、Kimi……）
- **闭环**：采集（聚合源 + Bing 检索 + 公众号文章）→ LLM 精选摘要 → 钉钉推送 → 运行记录
- 自带定时器（默认每天 10:30），也有「立即运行」按钮
- **本地数据库**：使用标准库 SQLite（`data.db`）持久化每天拉取的全部候选数据、AI 生成的快讯摘要和推送记录；控制台「历史记录」页按日期查看历史数据，支持板块筛选和关键词搜索。旧版 `runs.jsonl` 会在首次启动时自动迁移入库。

## 快速开始

```bash
cp config.example.json config.json   # 填入你的 API Key 和 Webhook
python app.py                        # 打开 http://127.0.0.1:8890
```

## 配置说明

| 配置项 | 说明 |
|---|---|
| topics | 资讯板块，每个板块含 queries（搜索词）、wechat_accounts（公众号名）、official_sites（官网） |
| channels | 推送渠道，type=dingtalk_flow，body 为 {"key": "内容"}，keyword 为钉钉关键词 |
| model | base_url（OpenAI 兼容）+ api_key + model |
| proxy | 外网检索代理，国内可留空 |
| schedule_time | 每日定时推送时间（HH:MM） |
| fresh_hours | 数据时效（小时），默认 24，所有来源（AI资讯/网页搜索/公众号）仅保留近 N 小时内的内容 |
| wechat_baidu_fallback | 未收录于 wechat2rss 公开源的公众号是否启用百度搜索+文章页校验兜底（默认 false，开启后较慢且命中率低） |

## 采集说明

- 网页搜索：百度搜索（带 Cookie 会话，自动过滤百科/知道等噪音站）
- 微信公众号：优先使用 wechat2rss 公开 RSS 源（`https://wechat2rss.xlab.app/list/all.html`，实时输出真实 mp.weixin.qq.com 文章链接）；未收录的公众号默认跳过，避免采到非该号内容
- 可选兜底：`wechat_baidu_fallback: true` 时，通过百度 `site:mp.weixin.qq.com` 搜索并抓取文章页校验公众号昵称（同时记住 `__biz`），只保留确实来自该公众号且为近期发布的文章

## 安全

`config.json`（含密钥）已被 .gitignore 排除，请勿提交真实密钥。
