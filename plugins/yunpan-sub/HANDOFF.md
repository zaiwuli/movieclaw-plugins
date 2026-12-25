# `yunpan-sub` 开发交接文档（AI 续开发指南）

> **当前版本**：`v0.25.10`（2026-12-24）
> **目标宿主**：MovieClaw 侧边栏插件（`runtime = "inline"`, `sdk = "^1.1"`，内置融合网盘秒传优先与爆米花适配）  
> **核心定位**：基于 CloudDrive2 Bearer Token（+ 可选 115 Cookie/扫码）的 115 云盘影视追更订阅与 MovieClaw 原生订阅智能分流插件；**零本地 FUSE 挂载，零第三方 Python 额外依赖**（仅使用 MovieClaw 运行时自带的 `fastapi`、`httpx`、`pydantic` 和 Python 标准库）。

### v0.23.1 前端维护

STRM 运行状态与配置分开加载。五个配置区独立记录编辑版本，程序回填目录须触发 input。草稿只在当前页面内保留。浏览器回归使用离线模拟接口测试慢响应、失败重试和账号脱敏。

---

### 0.9.5 ~ 0.15.0 核心演进（影巢代理一键授权 + MC 原生订阅智能分流）

- **影巢代理一键授权（`v0.9.5`）**：`providers/proxy_auth.py` + `providers/re0.py` 实现 HKDF-SHA256 签名会话与一键授权回调；服务端下发权威 `proxy_user_key` 与 `userid`，落库前经 `/api/v1/open/{userid}/me` 实时验真；`/state` 与 `/settings` 脱敏透出刷新到期剩余天数（≤3 天温和提醒）。
- **MC 原生订阅智能分流（`v0.10.0` ~ `v0.12.0`）**：新增 `plugin_core/mc_bridge.py`，纯官方 `HOST_OPS`（11 项权限）与 6 个订阅领域事件监听器（`created / more_episodes / download_started / download_stuck / deleted / fulfilled`），实现「有 115 网盘优先秒存 → 无源立即放行 PT → 超时 X 分钟未下到或卡死自动切回网盘」双通道协同；支持全部/按类型/指定订阅接管、批量控制（≤50 条）、单集缺集详情、冷门片指数退避、15 秒事件防抖、孤儿清理、退管自动恢复暂缓与七项健康体检。
- **画质门槛、死链自愈与三段闭环（`v0.13.0` ~ `v0.15.0`）**：新增枪版/分辨率/中字门控与 PT 失败阶梯低积分兜底；新增 24h 短时失效分享黑名单（`mc_dead_shares_v1`）自动顺延下一条 115 候选；新增「115 已秒存 → MC 已入库 · 爆米花可播」三段闭环追踪与超时定向补扫（最多 2 次，绝不全库扫描）、真实省流字节统计、脱敏原生战报通知及手机竖屏单手卡片适配。

---

0.4.0 新增受宿主认证保护的 POST `/providers/re0/profile`。授权变更遵循 unlock_lock、auth_lock 顺序，MP 凭据与原 OAuth 隔离。详见 README 的升级与授权章节。

## 1. 目录结构与文件职责

```text
yunpan-sub/
├── movieclaw-plugin.toml   # 插件元数据（0.25.10，runtime="inline"）、HOST_OPS 权限与通知事件声明
├── store.json              # 插件商店摘要元数据
├── cd2_115_sub.py          # MovieClaw 注册、调度、内嵌增强挂载和旧版符号再导出
├── plugin_core/
│   ├── auto_tidy.py        # 待整理目录发现、双层查重、手动指认归档、移动及定向扫描（含 409 重试）
│   ├── enhancements.py     # 内嵌融合增强：网盘秒传优先（drive-rapid-first）+ 爆米花适配（jellyfin-video-as-movie）
│   ├── models.py           # 配置、请求校验、版本与数据键
│   ├── routing.py          # 作品查询、媒体库选择与路径映射
│   ├── transfer.py         # 选集、字幕、洗版、核验清理、真实体积与只读预演
│   ├── mc_bridge.py        # MovieClaw 原生订阅智能分流、画质门控、死链自愈与三段闭环
│   ├── diagnostics.py      # 七项只读体检与安全错误分类
│   ├── activity.py         # 脱敏事件、字节裁剪与滚动统计
│   ├── episodes.py         # 只读分季矩阵、汇总与单集范围校验
│   ├── channels.py         # TG 缓存与频道同步
│   ├── delivery.py         # 投递与待确认收件箱
│   ├── engine.py           # 订阅调度、统一 Cookie 复用、STRM 联动钩子、批量操作与锁
│   └── routes.py           # FastAPI 路由与请求错误脱敏
├── p115_strm/              # 内嵌 115 STRM + 分享直连 302 播放引擎（含旧版 p115-library 兼容播放路由与统计）
│   ├── module.py           # 路由挂载、302/中转播放与 play_stats、异步存量重写任务
│   ├── life_strm.py        # 生活事件实时监听、3s 缓冲触发与定时增量兜底
│   ├── sync_engine.py      # 自有库/分享 STRM 同步引擎与定向扫库（含 409 重试）
│   ├── share_playback.py   # 按需单文件接收与批量到期缓存清理
│   └── drive_api.py        # 115 Web/App/M115/RSA/ECDH 协议与直链签名缓存
├── providers/              # 多源聚合、站点限速与影巢授权预算
│   └── circuit.py          # 进程内熔断、退避及单次恢复试探
├── cd2_client.py           # 纯 Python proto3 编解码 + CloudDrive2 gRPC-Web 客户端（含洗版后安全删旧文件）
├── sources.py              # PanSou/TG 抓取、4级频道抓名、统一片名清洗、质量打分、4道防串片校验、115 Cookie/扫码
├── web/
│   ├── index.html          # 纯结构 HTML（含应用内确认/输入弹窗、手动指认归档弹窗、移动端 5 格底栏与上滑菜单）
│   ├── app.css             # 深浅双主题与移动端样式
│   ├── core.js             # 追更、分流、整理、设置与弹窗控制器
│   ├── p115-hub.js         # 115 STRM、分享直连、目录树选择器与播放诊断前端
│   ├── icon.svg            # 侧边栏图标
│   └── manifest.webmanifest
├── CHANGELOG.md            # 版本变更记录（至 v0.25.0）
├── HANDOFF.md              # 本交接文档
└── README.md               # 用户使用说明
```

---

## 2. 核心架构与数据流

### 0.8.0 数据安全与健康接口

- `GET /state` 新增 `libraries_available`、`libraries_error`、`recent_activity`（最近 20 条）和 `activity_stats`（landed、upgraded、warnings、skipped）。`list_subs(readonly=True)` 只读旧键。手选库缺失时收件箱显示保留原值的占位项，提交返回 409。再次解析路径时禁止手选库回落到默认库。
- `GET /activity?sub_id=demo&kind=check&level=warn&limit=10` 按最新优先返回 `items` 和本次返回数量 `total`。参数均可省略，limit 为 1–120。`activity_log_v1` 最多 120 条、40000 UTF-8 字节。标题、摘要按固定事件类型生成，作品名通过 sub_id 在页面关联。`activity_minutes_v1` 独立保留最近 1440 个分钟的计数。事件写入串行，失败不会触发重复转存。`BoundedStore` 对每次 set 执行 63000 字节上限检查。
- `GET /health-matrix` 的四个来源提供 `circuit_state`、`consecutive_failures`、`cooldown_remaining_seconds`。`POST /health-matrix/reset?provider=tg` 要求宿主明确提供 `is_admin=true`，省略 provider 会清除四个来源的进程内熔断状态。旧请求通过代次检查丢弃过期结果。只读预演和健康体检不写活动、不刷新授权、不触发半开试探。
- 回归命令见下文。新增 `tests/test_v080.py` 使用 ASGI、MockTransport 和可交错读写的内存存储验证 48 部订阅并发、收件箱和模拟预算。

### 0.7.0 视觉重构与 P2 收口约定

- 前端 `src/web/index.html` 保持 100% 离线单文件随包静态资源（零外链 CDN、零 `localStorage`/`sessionStorage`），支持暗色影院与纸感亮色双主题、2:3 海报墙、沉浸式 Hero Banner 详情、收件箱新旧对比卡、卡片式骨架屏、TMDB 评分徽标与 `390×844` 手机竖屏深度适配（触控热区 ≥40px、零横向溢出）。
- `GET /inbox` 与 `GET /state` 共用 `_public_inbox_item()` 统一脱敏 `raw_text` 与 `password`；`POST /inbox/{item_id}/confirm` 支持可选 `expected_best_version` 与当前全局 `default_best_version` 串行核对（策略已变更时返回 409 并保留收件箱条目）。
- 单集定向检查（`POST /subscriptions/{sub_id}/check`）在拦截离线任务时统一对 `share_url` 执行 `.strip().lower()` 后判定 `magnet:` / `ed2k://`。
- `targeted()` 在 `allow_multi_season=True` 且显式单集定向检查非默认季时标记临时内部键 `_targeted_cross_season=True`（`persist()` 始终清除、绝不落盘），`_missing_for_resolution()` 仅对 `fee in ("free", "unlocked")` 放行免费延迟取链，付费解锁在未知总集数下严格 fail-closed 拒付。

### 0.6.0 接口和并发约定

- GET /subscriptions/{sub_id}/episodes 返回 seasons[].episodes[] 和 summary。每格包含 episode、code、status，已知媒体信息使用 quality、resolution、source、size 和 score。五种状态互斥。total_expected 为 landed_count、missing_count、pending_count 和 upgradable_count 之和，排除 excluded。/state 的 episode_summary 复用同一算法。
- POST /subscriptions/{sub_id}/dry-run 和 /check 保留无请求体调用。单集动作传 {"season":1,"target_episodes":[3]}，只接受一个范围内的集号。预演和矩阵通过 read_sub 读取旧键，不触发迁移。实际检查在成功与失败路径都恢复原订阅范围。
- POST /subscriptions/batch 接受 {"action":"pause","ids":["sub_a","sub_b"]}。action 允许 pause、resume、check，ids 为 1 至 30 个不同的订阅 ID。results 逐项给出 sub_id、ok、状态或 diagnostic。批量检查跨批次串行，两次启动至少间隔 pace_seconds，最低 0.25 秒。
- 检查、编辑、暂停、启用和删除共用每订阅异步锁。轮询拿到锁后复查状态。多个订阅共享目标目录时，实盘查重至洗版清理按目标目录串行，预演不占用该锁。存储锁仅保护本地迁移及索引更新。积分与凭据仍按 unlock_lock、auth_lock 顺序加锁。异常只返回固定中文分类、原因与建议，诊断中不得拼接原始响应。

### 2.1 分键存储与 64KB 安全隔离
- MovieClaw `PLUGIN_DATA` 单键硬限制 `64KB`，`v0.2.0` 已改为分键存储并带自动平滑迁移：
  - 订阅索引 `sub_index_v2` + 单条订阅 `sub_<id>`（实际写入或轮询时迁移旧 `subscriptions_v1` 并清理旧键）；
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

### 2.5 云端自动整理

独立任务每分钟检查是否启用和到期。配置、统计和最近 1000 个文件指纹分别使用 auto_tidy_cfg_v1、auto_tidy_log_v1 和 auto_tidy_sha1_v1。GET /auto-tidy/config、PUT /auto-tidy/config、GET /auto-tidy/status、POST /auto-tidy/dry-run、POST /auto-tidy/run 和 POST /auto-tidy/reset-sha1 共用宿主认证。运行时重新校验所有媒体库目录与路径映射，和订阅转存共享目标目录锁。预演只读 CD2 目录和元数据，不调用媒体库扫描。整理与订阅洗版和暂存清理相互独立。

预演和执行按来源完整路径排序后取每轮上限，ignored_small 统计全部过小的视频。实时 HTTP 响应携带文件名并标记 no-store，调度输出省略 items，持久化历史只含 time、counts、scan_failures、ignored_small、cleaned_empty_dirs。状态中的 sha1_cache_count 为指纹缓存数量，重置操作与执行共用锁。

cleanup_empty_dirs 默认关闭。仅实际移动成功后沿来源文件的父目录向上尝试，每层校验路径、目录类型并强制刷新子项，确认空列表才执行普通 DeleteFile，遇到非空或异常立即停止，不清理来源根。二级规则可视化编辑沿用 category_rules 数组，按显示顺序匹配。

内联宿主的认证依赖在 SafeRoute 内部执行。MovieClaw AppException 由宿主异常处理器响应，插件保留自身参数校验与未知错误的脱敏处理。

## 3. 后端 API 路由一览（前缀 `/api/v1/plugins/yunpan-sub`）

| 方法与路径 | 说明 |
|---|---|
| `GET /state` | 返回版本号、配置状态、TG 频道/别名/抓取元数据、全部订阅、待确认收件箱、MovieClaw 媒体库列表、上次轮询摘要 |
| `GET /settings` / `PUT /settings` | 读写配置（含 `tg_channel_aliases`、配额、洗版与偏好项；密钥字段脱敏 `***`） |
| GET /health-matrix | 并发只读体检 |
| POST /dry-run-preview | 新建前只读预演 |
| POST /subscriptions/{sub_id}/dry-run | 已保存订阅只读预演 |
| `POST /settings/test-cd2` | 测试 CD2 连通性与暂存目录状态 |
| `POST /settings/test-tg` | 测试 TG 公开频道连通性、延迟与自动抓名 |
| `POST /115/qr/start` / `GET /115/qr/poll` | 115 App 扫码登录获取并加密保存 `cookie_115` |
| `POST /search-title` | 调 MovieClaw `search.titles` 并补充 `is_anime` 与 `has_homonym_conflict` |
| `POST /preview-route` | 实时预演目标媒体库、路由理由、映射状态与最终 CD2 落盘路径 |
| `POST /providers/re0/resolve` | 单条免费取链，发生价格变化时返回收费状态 |
| `POST /providers/re0/pending/clear` | 管理员核对未扣分后解除单条拦截，保留当日预占 |
| `GET /search-resources` | 多源只读搜索（含画质规格标签 `specs`，不解析无链资源） |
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

1. **预演抽屉与内联操作**　Dry-Run 抽屉使用 `<dialog id="simulation">`，其余面板保持内联。提示条使用页内粘性定位。待确认收件箱（`#inboxPanel`）、详情编辑（`#subDetailPanel`）、片源结果（`#resSearchBox`）、海报确认栏（`#dock`）均为页面内联毛玻璃卡片。
2. **透明毛玻璃 + 高对比强调色**：继承 MovieClaw iframe 透明背景，保持独立高对比亮蓝 `--accent`（`#2563eb` / `#3b82f6` / `#60a5fa`），切勿绑定 `--mc-accent`。
3. **命名统一**：所有用户可见 UI 文案与文档一律写 **MovieClaw**，不写 `MC`。
4. **TG 频道显示三层优先级**：用户手动备注（`tg_channel_aliases`）> 自动 4 级抓名缓存（`tg_ch_meta_v1`）> 内置默认 5 频道中文名 > `@用户名`。

---

## 5. 本地验证与打包命令

```bash
# 从仓库根目录运行，使用项目虚拟环境
python3 -B -m unittest discover -s tests -v
node tests/web.js
node tests/browser.js
python3 -B build.py
shasum -a 256 dist/yunpan-sub-0.25.10.mcplugin
```
