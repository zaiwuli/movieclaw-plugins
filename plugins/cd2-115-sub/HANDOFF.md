# `cd2-115-sub` 开发交接文档（AI 续开发指南）

> **当前版本**：`v0.2.0`（2026-12-17）  
> **目标宿主**：MovieClaw 侧边栏插件（`runtime = "process"`, `sdk = "^1.1"`）  
> **核心定位**：基于 CloudDrive2 Bearer Token（+ 可选 115 Cookie/扫码）的 115 云盘影视追更订阅与自动入库插件；**零本地 FUSE 挂载，零第三方 Python 额外依赖**（仅使用 MovieClaw 运行时自带的 `fastapi`、`httpx`、`pydantic` 和 Python 标准库）。

---

## 1. 目录结构与文件职责

```text
cd2-115-sub/
├── movieclaw-plugin.toml   # 插件元数据（0.2.0）、HOST_OPS 权限与通知事件声明（含 pending 事件）
├── store.json              # 插件商店摘要元数据
├── cd2_115_sub.py          # 主入口、SubEngine 核心状态机、分键存储迁移、路由预演、待确认收件箱与 FastAPI 路由
├── cd2_client.py           # 纯 Python proto3 编解码 + CloudDrive2 gRPC-Web 客户端（含洗版后安全删旧文件）
├── sources.py              # PanSou/TG 抓取、4级频道抓名、统一片名清洗、质量打分、4道防串片校验、115 Cookie/扫码
├── web/
│   ├── index.html          # 单文件前端 UI（无构建、透明毛玻璃、无 <dialog> / position: fixed、亮蓝 --accent）
│   ├── icon.svg            # 侧边栏图标
│   └── manifest.webmanifest
├── tests/
│   └── test_plugin.py      # 全量单元测试 + Mock 端到端测试（覆盖 P0/P1/4道防线/64KB压测）
├── CHANGELOG.md            # 版本变更记录（至 v0.2.0）
├── HANDOFF.md              # 本交接文档
└── README.md               # 用户使用说明
```

---

## 2. 核心架构与数据流

### 2.1 分键存储与 64KB 安全隔离
- MovieClaw `PLUGIN_DATA` 单键硬限制 `64KB`，`v0.2.0` 已改为分键存储并带自动平滑迁移：
  - 订阅索引 `sub_index_v2` + 单条订阅 `sub_<id>`（首次访问自动迁移旧 `subscriptions_v1` 并清理旧键）；
  - TG 频道索引 `tg_ch_index_v2` + 单频道缓存 `tg_ch_<ch>`（每频道独立限流 `44KB` / 120 条，首次自动迁移旧 `tg_cache_v1`）；
  - TG 频道元数据 `tg_ch_meta_v1`（缓存 4 级抓名 `fetched_title` + 7 天 TTL，绝不覆盖 `settings.tg_channel_aliases` 手动备注）；
  - 待确认收件箱 `pending_inbox_v1`（限流 `48KB` / 40 条）。

### 2.2 MovieClaw 原生分库路由与零下载器支持
- `SubEngine.resolve_auto_library()` **首选** `subscriptions.preview-download-routing(kind, tmdb_id, title, year)`：即使 MovieClaw 未配置任何 qBittorrent/Transmission 下载器，该接口仍完整执行 `route_for_tmdb` 并返回 `library_id`、`library_name`、`route_matched`、`route_reason`、`entry_dir`。
- 降级调 `dl.resolve-target` 时严格核验返回的 `tmdb_id` 与候选唯一精确匹配（绝不盲取 `pool[0]`）。
- 兜底顺序严格锁定为：`is_default=True` → 无 `match_rules` 同类型库 → 同类型库，防止落入排在前面的专用收藏范围库。
- 目录定位优先选用 `cloud_folders` 中 `is_primary=True` 并兼容 `primary_root`；有 `entry_dir` 时优先对齐 MovieClaw 命名模板。

### 2.3 同名动漫 / 真人剧防串片（4 道防线）
1. **防线 1（年份强校验）**：候选标题/目录含明确年份且与订阅年份偏差 > 1 年 → 直接拒收并计入 `last_stats`。
2. **防线 2（动漫 ↔ 真人双向特征互斥）**：`is_anime=True` 排除真人版/电视剧/陆剧/国剧/主演；`is_anime=False` 排除动漫/动画/国漫/番剧/OVA/3D动画。
3. **防线 3（转存前 `share/snap` 真实文件名复核）**：后台搜索模式转存 115 分享前检查分享内真实文件/目录名，拦截标题含糊但内容串片的分享。
4. **防线 4（关键词与同名模糊保护）**：支持 `include_keywords` / `exclude_keywords`；对标记 `has_homonym_conflict` 的作品，既无年份又无动漫/真人信号的模糊资源不盲目转存。

### 2.4 多季隔离、实盘查重与可选洗版
- **多季隔离**：`allow_multi_season=False`（默认）严格仅收当前订阅季；开启后按每个视频解析出的真实季号动态分入 `Season 01 / Season 02 / ...`。
- **实盘查重**：入库前先扫描 CD2 目标目录 `_scan_cloud_baseline`，避免历史已落地文件重复搬运。
- **可选洗版 (`best_version`)**：默认关闭；开启后基于纯 Python `score_media_quality`（分辨率/片源/编码/动态范围/中字，先判无中字与生肉再判中字）与 `upgrade_size_threshold_mb` 判定，**先搬新文件成功后再通过 `delete_replaced_file` 安全删旧文件**。

---

## 3. 后端 API 路由一览（前缀 `/api/v1/plugins/cd2-115-sub`）

| 方法与路径 | 说明 |
|---|---|
| `GET /state` | 返回版本号、配置状态、TG 频道/别名/抓取元数据、全部订阅、待确认收件箱、MovieClaw 媒体库列表、上次轮询摘要 |
| `GET /settings` / `PUT /settings` | 读写配置（含 `tg_channel_aliases`、配额、洗版与偏好项；密钥字段脱敏 `***`） |
| `POST /settings/test-cd2` | 测试 CD2 连通性与暂存目录状态 |
| `POST /settings/test-tg` | 测试 TG 公开频道连通性、延迟与自动抓名 |
| `POST /115/qr/start` / `GET /115/qr/poll` | 115 App 扫码登录获取并加密保存 `cookie_115` |
| `POST /search-title` | 调 MovieClaw `search.titles` 并补充 `is_anime` 与 `has_homonym_conflict` |
| `POST /preview-route` | 实时预演目标媒体库、路由理由、映射状态与最终 CD2 落盘路径 |
| `GET /search-resources` | 并行聚合搜索 PanSou + TG 频道片源（含画质规格标签 `specs`） |
| `POST /subscriptions` | 创建订阅（自动记录 `auto_library` / `route_matched` / `route_reason`） |
| `PUT /subscriptions/{sub_id}` | 更新订阅设置（`library_id: null` 即时重算自动分库；支持防串片词、多季与洗版开关） |
| `DELETE /subscriptions/{sub_id}` | 删除订阅 |
| `POST /subscriptions/{sub_id}/check` | 立即检查单条订阅（返回入库列表与结构化跳过统计 `stats`） |
| `POST /poll` | 立即执行全量追更轮询 |
| `POST /deliver` | 外部投递文本/链接（三档置信度门控：高置信自动入库，歧义/低置信/合集包进待确认收件箱） |
| `GET /inbox` / `POST /inbox/{id}/confirm` / `DELETE /inbox/{id}` | 待确认收件箱列表、人工确认入库与忽略删除 |
| `GET /tg/items` / `POST /tg/sync` / `GET /tg/image` | TG 本地缓存检索（支持 `live=1` 搜频道全历史）、手动增量同步（附带 4 级抓名）、白名单封面图代理 |

---

## 4. 已锁定的设计规范与用户偏好（请严格遵守）

1. **禁止任何弹窗 / 悬浮遮罩**：全站不使用 `<dialog>`，也不使用 `position: fixed` 底部悬浮条（连 `.toast` 也改为页内 `position: sticky`）；所有待确认收件箱（`#inboxPanel`）、详情编辑（`#subDetailPanel`）、片源结果（`#resSearchBox`）、海报确认栏（`#dock`）均为页面内联毛玻璃卡片。
2. **透明毛玻璃 + 高对比强调色**：继承 MovieClaw iframe 透明背景，保持独立高对比亮蓝 `--accent`（`#2563eb` / `#3b82f6` / `#60a5fa`），切勿绑定 `--mc-accent`。
3. **命名统一**：所有用户可见 UI 文案与文档一律写 **MovieClaw**，不写 `MC`。
4. **TG 频道显示三层优先级**：用户手动备注（`tg_channel_aliases`）> 自动 4 级抓名缓存（`tg_ch_meta_v1`）> 内置默认 5 频道中文名 > `@用户名`。

---

## 5. 本地验证与打包命令

```bash
# 1. 语法编译检查
python3 -m py_compile cd2_115_sub.py sources.py cd2_client.py

# 2. 运行全部单元测试
python3 -m unittest discover -s tests -v

# 3. MovieClaw 官方插件静态校验（0 error）
PYTHONPATH=/home/zq/projects/MovieClaw/src /home/zq/projects/MovieClaw/.venv/bin/python \
  /home/zq/projects/MovieClaw/src/movieclaw_agent/builtin-skills/movieclaw-plugin-dev/scripts/check_plugin.py \
  /path/to/cd2-115-sub
```
