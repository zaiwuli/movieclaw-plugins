# Changelog

## v0.3.0 (2026-12-29)

- **刮削主源切换为 Aeterna，MetaTube 兜底**：
  - 新增 `aeterna.py` 客户端（`X-API-Key` 鉴权、`trust_env=False` 直连）：刮削先走本地库并发档（`online=false`），未命中/关键字段缺失再联网串行补全（服务端单槽位，503 按 `Retry-After` 重试）；仍缺字段时 MetaTube 字段合并兜底（Aeterna 优先、仅补缺失，中文演员名/头像与图片代理保留）。未配置 Aeterna 时保持原 MetaTube 刮削；人工选定 MetaTube 候选时尊重人工选择。
  - 海报/fanart 走 Aeterna 图片代理同源下载并复用现有 Pillow 裁切；图片下载白名单放行已配置的 Aeterna 主机（含内网 IP），其余内网地址仍拦截防 SSRF。
- **资源搜索换 Aeterna 磁力展示**：移除原藏经阁客户端、路由、设置与页签；新增「Aeterna 资源」页签（`GET /aeterna/torrents` 插件内分页、站点/中字/无码/4K/免费筛选、做种/大小排序、封面按番号懒加载、一键复制磁力；精确番号搜不到时自动变体/前缀回退过滤）。不做推送下载，manifest 权限不变。
- **设置变更**：新增 `aeterna_base_url`（默认 `http://192.168.31.2:7788`）、`aeterna_api_key`（加密保存、前端脱敏）、`aeterna_page_size`（默认 48）；旧版本残留设置字段被忽略不报错。

## v0.2.3 (2026-12-23)

- **修复 Kura 资料库海报无法显示的问题**：
  - 根因：Kura 后端将 `img_list` 图片 URL 统一封装为相对路径 `/api/v1/img-proxy/?url=...`，前端直接渲染导致浏览器向 MovieClaw 宿主源请求 404。
  - 新增插件内代理接口 `GET /kura/image?src=<urlencoded>`（零直接磁盘 I/O、走 `KuraClient` `trust_env=False` 直连 + `X-API-Key`、`Cache-Control: private, max-age=86400`），并在 `kura.py` 中增加 `normalize_cover_path()` 与严格 SSRF 校验（仅允许已配置 `kura_base_url` 上的 `/api/v1/img-proxy/...` 与公网图片 URL，拦截内网/回环 IP 与非图片响应）。
  - 前端 `renderKura()` 改为请求 `${API_BASE}/kura/image?src=${encodeURIComponent(it.cover_url)}`，加载失败时通过 `onerror` 优雅回退为占位符卡片。

## v0.2.2 (2026-12-23)

- **Kura 推送下载改为匹配 Kura 后端下载规则**：
  - `kura.py` 与 `/kura/push` 改为调用 `GET /api/v1/articles/download?article_id=<id>`（不再调用 `/api/v1/articles/download/manul`，也不再传递 `downloader` / `save_path`），直接由 Kura 后端根据其 `Rule` 规则选择下载器与保存路径。
  - 移除前端设置页的 `下载器`（`cfgKuraDownloader`）与 `保存路径模板`（`cfgKuraSavePath`）输入框；历史 `settings_v1` 若含该字段仍可兼容读取、不报错。
  - 在「Kura 藏经阁资料库配置」卡片底部新增 **「保存 Kura 设置」** 主按钮，与「测试 Kura 连接」并排，保存后原地微反馈并写入运行日志。

## v0.2.1 (2026-12-23)

- **隐私与安全清理**：
  - 清空默认 `kura_base_url`（由内网地址改为默认留空 `""`），前端占位符改为通用示例 `http://your-kura-host:8001`，初始化不再回退至内网地址。
  - 移除前端占位符与文档中的个人 Kura Key 名称及测试文件中的真实 API Key 明文，改为占位地址与通用防泄露正则断言。
  - 更新 `DEV_PLAN.md` 与 `CHANGELOG.md` 历史记录中的内网地址表述。

## v0.2.0 (2026-12-22)

- **新增第 6 个页签「Kura 资料库」**（海报墙之后）：直连 Kura 藏经阁后端选片并一键推送下载。
  - 新增 `kura.py` 异步客户端：`POST /api/v1/articles/search` 服务端分页搜索、`GET /api/v1/articles/download/manul` 推送、`GET /api/v1/articles/categories` 筛选项、连通性测试；`X-API-Key` 鉴权，自建 httpx 客户端固定 `trust_env=False` 直连，避开 `HTTP_PROXY` 误走代理 502；`save_path` 模板原样透传由后端展开。
  - 设置扩展 `settings_v1`：`kura_base_url`（默认留空）、`kura_api_key`（加密保存、前端脱敏）、`kura_downloader`（默认 `clouddrive`）、`kura_save_path`（默认 `{section}/{category}`）、`kura_page_size`（默认 48）。
  - 卡片展示封面 `img_list` 首图、标题、番号、网站、分区/分类、大小 MiB、磁力数、发布日期与 `in_stock` 已下载徽标；关键词 + 网站/分区/分类筛选；推送成功即标记「已下发」，不二次确认、重复点重复下发。零 `<dialog>`、零 `position: fixed`，沿用毛玻璃与亮蓝 `--accent`。
  - 基于 `v0.1.16` 基底合入，完整保留 `v0.1.14`–`v0.1.16` 全部功能（远程词库 `mappings.py`、默认 `mdcx`、非阻塞冷启动、本地合并头像索引 + 按需懒缓存、`metatube_avatar_fallback` 开关与设置页重构）。

## v0.1.16 (2026-12-18)

### 演员头像与远程表全面提速
- **本地合并索引 + 按需懒缓存（方案 B）**：将本地缓存的 Gfriends `Filetree.json` 与女优别名归一表在内存中毫秒级合并为 `actor_key → Gfriends URL` 最终表；海报墙全程仅请求插件本地 `/actors/{actor_key}/avatar` 接口（不直连外链），浏览到未落盘演员时按需拉取裁切并缓存到本地，并发去重且兼容旧别名（如日文名）本地缓存免重下。
- **MetaTube 头像兜底改为可选开关（默认关闭）**：新增 `metatube_avatar_fallback` 设置项（默认关闭），避免 Gfriends 未命中时串行探测 MetaTube 拖慢补拉；开启时探测上限也从 4 次收紧为 2 次。
- **三张远程表统一非阻塞冷加载**：`gfriends.py` 补齐 `allow_network=False` 非阻塞本地缓存加载与 `asyncio.to_thread` JSON/索引构建，并与别名表、标签表一起在后台异步刷新热更新快照。
- **全局代理连接池复用**：新增按代理地址复用的长驻 `httpx.AsyncClient` 连接池，封面图、背景图、头像、MetaTube 与三张远程表在配置代理时均可复用 Keep-Alive。
- **刮削与批量补拉提速**：刮削新片阶段改为毫秒级查内存最终表回填 `actors[].thumb`（不再阻塞下载裁切头像）；批量补拉放宽下载并发、NFO 重写改为并发执行，并移除结束时多余的 `invalidate_wall_cache()`。

## v0.1.15 (2026-12-18)

### 默认远程词库调整
- 远程女优别名归一表默认源切换为上游官方仓 `sqzw-x/mdcx`（`mapping_actor.xml`），设置页预设保留 `MDCx` 与 `JavSP`（仍支持自定义任意 URL）。
- **优化冷启动与首屏加载速度**：`_get_wall_snapshot` 持锁路径改为仅读本地 `PLUGIN_FILES` 缓存（`allow_network=False`），远程映射表拉取与 TTL 过期更新移至后台非阻塞任务完成后原地热更新，彻底消除外网慢/超时拖慢启动与 `/state` 首屏的问题。

## v0.1.14 (2026-12-18)

### 新增与优化
- **远程女优别名归一映射**：新增 `mappings.py`，复用 `PLUGIN_FILES` IPC gzip 缓存（24h TTL + ETag 304，零宿主机直写），默认接入 `zaiwuli/Jav-Actors-Mapping`，内置 `MDCx` / `JavSP` 预设与自定义 URL；多人共享的歧义 `keyword` 自动剔除，手动别名作为轻量覆盖层优先于远程表。
- **远程标签 / 类别清洗**：默认接入 `sqzw-x/mdcx` 的 `mapping_info.xml`（支持 `AVDCx` 预设与自定义 URL），自动按目标语言归一标签并剔除标记为「删除」的垃圾标签。
- **目标语言与 NFO 同步**：支持配置映射目标语言（`zh_cn` / `zh_tw` / `jp`），并可选择写入 `.nfo` 时同步应用归一后的女优名与清洗标签（尊重字段锁定）。
- **设置页重构与界面精简**：导航标签「设置与别名」更名为「设置」，按连接配置 / 头像与映射词库 / 高级折叠区重构布局；「图片直连白名单」与「手动女优别名覆盖」收进原生 `<details>` 折叠面板；海报墙库筛选默认文案由「全部已绑定 video 库」精简为「全部」。

## v0.1.13 (2026-12-18)

- **彻底修复大库（2,000+ 条目）在 NAS 上首页反而变慢的 3 个根因**：
  - **永久进程内存热缓存 + 启动后台预热**：移除 `_wall_snapshot` 的 30 秒自动过期，重型台账与图片集合一旦建立常驻进程内存永不过期（仅手动刷新 `?refresh=true` 或重启时重建）；将轻量库列表概览（60 秒刷新）与重型作品台账彻底解耦，绝不因库状态刷新重扫全库；插件启动时通过 `ctx.task(engine.prewarm_wall_cache(), name="prewarm")` 非阻塞后台预热，升级/重启后首次进页即命中热内存。
  - **砍掉两处 `while True` 重拉死循环 + O(1) 原地增量更新**：彻底移除冷加载与概览装配中的重试循环，冷加载期间的并发写入缓冲并在加载完成后原地重放（0 次丢弃重拉）；所有写路径（作品、条目、海报/背景图、演员头像、别名、库绑定、设置）改为 O(1) 原地增量更新内存，后台并发刮削或补拉头像期间首页与翻页全程 0 次全量重扫。
  - **冷加载 1 轮全并发**：预热及 `?refresh=true` 时把 `settings`、`list_video_libraries`、`list_library_configs`、`list_works`、`get_actor_aliases`、`list_cached_names`、`list_cached_avatars` 全部放进同一轮 `asyncio.gather`，消除三段串行瀑布延迟。

## v0.1.12 (2026-12-18)

- 首屏只加载 48 张作品卡片和待处理数量。搜索、筛选与滚动翻页由服务端查询，下一页直接追加到现有海报下方。
- 点击海报再取完整详情。待处理队列、日志、任务和别名在打开对应页面时加载。快速切换筛选或关闭详情会取消旧请求。
- 作品、条目、分面和图片索引在插件进程内复用 30 秒，写入时立即失效。新增 1,000 部作品的接口压测与并发缓存回归测试。

## v0.1.11 (2026-12-18)

- **彻底修复点击空白处与按 `Esc` 自动收起详情不生效的问题**：
  - 精简海报墙点击事件委托：移除对 `.page-head` / `.toolbar` / `#actorChipsBar` / `#wallSentinel` 整块空白区的误屏蔽，只要点击目标不在 `#detailPanel`、`.poster-card` 及交互控件内，任意空白处立即收起详情（详情未展开时同步支持点击空白处取消单演员筛选）；
  - 为 `#detailPanel` 增加 `tabindex="-1"` 与 `outline: none`，展开详情时主动拉入 iframe 与面板键盘焦点（`window.focus()` + `box.focus({ preventScroll: true })`），并将 `Escape` 监听挂至 `window` 捕获阶段（兼容 `Escape`/`Esc`/`keyCode === 27`，详情未展开时按 `Esc` 也可一键取消单演员聚焦）。

## v0.1.10 (2026-12-18)

- **根治点击「清除筛选」时的整页与工具栏左右位移**：
  - `html` 启用 `scrollbar-gutter: stable;`，避免筛选前后纵向滚动条显隐引起的整页左右跳动；
  - `#wallClearFiltersBtn` 固定宽度（`min-width: 108px; flex: 0 0 108px; font-variant-numeric: tabular-nums;`），「清除筛选」与「清除筛选 (N)」切换零位移。
- **防止切换大图/紧凑时误触「补拉头像」**：
  - 海报墙演员条右侧只保留「头像：大图 / 紧凑」单个按钮（后台补拉进行中时仅旁显只读进度文字），将低频维护按钮「补拉演员头像」（`#syncAvatarsBtn` + `#avatarSyncHint`）归位至「设置与别名」页的 Gfriends 镜像配置区。
- **空白处点击交互优化**：
  - 选中单演员后，点击演员头像栏或海报墙背景空白处即可取消演员筛选并恢复全部热门演员头像列表；
  - 展开影片详情后，点击详情面板与海报卡片之外的任意空白处（或按 `Esc` 键）自动收起详情。

## v0.1.9 (2026-12-18)

- **优化演员筛选栏大图模式排版与尺寸**：
  - 将 `#actorChipsBar` 重组为上下两层（顶栏左侧「演员筛选」+ 右侧 `头像：大图/紧凑`、`补拉头像` 与异步进度；下方 `#actorChips` 铺满 100% 宽度）；
  - `.actor-chips-large` 改为 `flex-wrap: wrap; overflow-x: visible;` 全宽自动换行，彻底取消横向滚动；
  - 大图模式头像由 `72px × 72px` 放大至 **`104px × 104px`**（`font-size: 32px`，匹配后端 `240 × 240` 高清人像缓存），单卡同步扩大至 `124px` 宽，姓名清晰醒目（`13px` / `font-weight: 600`）；
  - **选中单演员聚焦交互**：选中某位演员后（点头像、下拉框或详情页演职员均可，包含排在热门榜之外的长尾演员），演员头像区自动收拢为只显示这 1 位被选中演员的头像卡片，瞬间释放上方空间专心浏览她的全部作品；再次点击该头像卡片或点「清除筛选」即恢复完整热门演员列表。

## v0.1.8 (2026-12-18)

- **Gfriends 头像镜像改为「一键切换预设 + 自由手动输入」**：移除易被浏览器文本过滤的 `<datalist>`，在设置页提供独立通栏的 `jsDelivr（国内直连）` / `GitHub Raw` 一键切换按钮 + 「自定义镜像」状态标 + 自由编辑输入框，不破坏 `.form-grid` 同行输入框水平对齐。
- **彻底修复点击「补拉头像」同步卡死无响应**：
  - `POST /actors/sync-avatars` 默认改为后台异步执行（`async_run=True`），毫秒级返回并防重复并发；新增 `GET /actors/sync-status` 实时暴露阶段进度（`loading_index` / `fetching` / `updating_nfo` / `done` / `error`），`try/finally` 确保永不永久卡在 `running=True`；
  - 前端点击「补拉头像」立即显示 `正在启动…`，随后每 1.5 秒轮询进度实时展示 `拉取索引中…` → `补拉头像 X/Y（+Z）` → `回写 NFO M/N` → `已补齐 Z 位 ✓`，每新增 15 位头像及结束时自动刷新海报墙，页面刷新后若后台仍在运行则自动续接轮询。
- **演员头像筛选栏新增「大图 / 紧凑」一键切换 & 240px 高清人像裁切**：
  - 演员条右侧新增 `id="actorSizeToggleBtn"`（`头像：紧凑` / `头像：大图`，状态持久化到 `localStorage`），大图模式以横向可滚大卡片展示 `72px × 72px` 清晰看脸圆头像与下方演员名/作品数，选中带亮蓝光圈；
  - `crop_avatar_jpeg` 默认裁切分辨率提升至 `240 × 240`，2x 高清屏大图模式依然锐利不糊。

## v0.1.7 (2026-12-18)

- **修复「已刮 / 总数」大库统计显示**：`list_libraries_with_diagnosis()` 读取 MovieClaw 媒体库真实总数 `mc_lib["stats"]["item_count"]`，返回 `stats.library_total`、`stats.tracked` 与 `stats.total = max(library_total, tracked)`，大库流式刮削中途准确显示如 `160 / 1944`。
- **修复海报墙筛选下拉框挤压搜索框抖动**：为 `.toolbar select` 固定宽度（`width: 152px; max-width: 152px; flex: 0 0 152px;` + `text-overflow: ellipsis`），切换任意长度演员/厂牌/系列/库名时搜索框零抖动。
- **新增一键「清除筛选」按钮**：海报墙工具栏新增 `wallClearFiltersBtn`，实时汇总 7 项筛选条件数并高亮显示（如 `清除筛选 (2)`），一键复位全部筛选并重置无限滚动哨兵。
- **双源演员头像引擎（Gfriends `Filetree.json` 极速主源 + MetaTube `/v1/actors/search` 互补）与圆形头像筛选栏**：
  - 新增 `gfriends.py`（参考官方 `actor-avatar`）：支持拉取 Gfriends `Filetree.json`（默认 jsDelivr 国内直连，设置页可切换 GitHub Raw 或自定义镜像），`Accept-Encoding: gzip` + `If-None-Match` 304 复用，全经 `PLUGIN_FILES` IPC 缓存 `filetree.json.gz`（24h TTL，零直接磁盘 I/O），内存索引支持 NFKC / 日文重复符展开 / 括号别名拆解 / `AI-Fix-` 优先；
  - 互补源支持影片自带 `actor.thumb` 与 MetaTube `/v1/actors/search`（含 7 天未命中冷却去重）；
  - 解析到的公网头像 URL 自动写入 `work.actors[].thumb` 与 `<stem>.nfo` `<thumb>`，一举点亮 MovieClaw 原生 `video` 库演职员头像，同时经 Pillow 160×160 居上人像裁切与 `PLUGIN_FILES` 缓存提供 `GET /actors/{actor_key}/avatar` 与 `POST /actors/sync-avatars`；
  - 海报墙 `#actorChips` 升级为带圆形头像的演员筛选条（无图优雅回退首字圆标、右侧「补拉头像」一键补全存量演员头像并同步回写 NFO），作品详情页演员标签同步带圆形小头像并支持点击筛选。

## v0.1.6 (2026-12-18)

- **海报墙滚动自动无限加载（`IntersectionObserver`）**：
  - 移除手动「加载更多」按钮，改用原生 `IntersectionObserver`（`rootMargin: '420px 0px'`）监听 `#wallGrid` 底部哨兵 `#wallSentinel`，滑动至距底部 420px 时自动无缝追加下一批 48 张海报卡片；
  - 底部哨兵显示极简进度文案（`滑动自动加载更多（已显示 X / Y 部）` / `已显示全部 Y 部`），并保留点击哨兵兜底加载；
  - 完整处理边界场景：筛选/搜索/切库重置后自动重新观测；4K 大屏首屏高度不足时通过 `requestAnimationFrame` 自动补齐直至铺满视口；切换离开海报墙 Tab 时自动 `disconnect()` 暂停观测，切回时恢复且不泄露重复 observer。

## v0.1.5 (2026-12-18)

- **恢复 `v0.1.1` 风格封面高斯模糊隐私遮挡效果**：
  - 移除 `v0.1.2~v0.1.4` 的纯暗色斜纹遮罩（`.wall-masked`），恢复 `.wall-blurred` 高斯模糊视觉（开启时 `filter: blur(18px) brightness(0.75); transform: translateZ(0) scale(1.08);`，悬停时平滑过渡至 `filter: blur(6px) brightness(0.88)`）；
  - 顶栏与设置页开关文案恢复为「封面模糊：开 / 关」与「默认开启封面模糊」；
  - 完整保留 `v0.1.2~v0.1.4` 全部性能优化（零 `backdrop-filter`、`content-visibility: auto`、48 张增量分页、大库流式 Worker 池与分片批量写盘、设置页 `Bearer Token` 基线对齐）。
- **取消大库同步时反复整库重刷，改为全程精准逐条刷新**：
  - 移除同步循环中每 50 条及收尾调用 `library.metadata.refresh-library` 重刷全库的逻辑；无论媒体库规模多大，一律仅对刚实际写出/更新旁车的那一部指定影片精准调用 `library.items.refresh-metadata(library_id, media_item_id)`（随并发刮削节奏平滑执行、边刮边点亮原生海报、绝不重复刷未改动影片）；
  - `library.metadata.refresh-library` 仅保留给用户手动点击维护区「整库刷新原生海报」按钮时显式触发。

## v0.1.4 (2026-12-18)

- **根治千级大库同步卡死与 6 分钟超时重试**：
  - **彻底移除前置全量 `library.items.get` N+1 风暴**：清单拉取支持逐页进度回报（`on_page`）；库诊断仅在无缓存路径时最多抽样 1~3 条 `get_library_item`，毫秒级完成；
  - **增量跳过零 IPC**：已入账且已刮削/忽略条目在内存预筛选阶段直接跳过，0 次 `library.items.get`、0 次写盘 IPC；
  - **固定 Worker 池 + 流式按需拉详情 + 断点续刮**：固定 `cfg.concurrency` 个 Worker 消费待处理队列（不再一次性拉起上千协程），2 秒内输出真实 `determinate` 进度条与心跳；每完成 10 条及取消/异常 `finally` 时强制批量落盘，中途取消 0 丢进度、二次启动秒级断点续刮；
  - **大库原生刷新防刷爆任务队列**：待处理条数 `<= 15` 保持逐条 `library.items.refresh-metadata` 秒级生效；`> 15` 自动切换为每累计写出 50 条新旁车及整轮收尾触发 1 次 `library.metadata.refresh-library`。
- **存储并发安全与分片批量写盘**：`SplitKeyStorage` 为 `items` / `works` / `attempts` / `aliases` / `logs` / `jobs` 全面加上按分片 key 的 `asyncio.Lock` 消除并发 read-modify-write 丢数据竞态；新增 `save_items_batch()` 按 25 条/片聚合写盘（兼容读取旧版 `item_*` 单条键），失联对账仅批量回写发生变化的条目。
- **修复设置页输入框水平对齐**：精简 `web/index.html` 设置页 `<label for="cfgToken">` 为 `Bearer Token`（将加密与 `***` 提示移入 `placeholder`），并为 `.form-grid` 加上 `align-items: end;`，确保同行所有输入框严格水平对齐。

## v0.1.3 (2026-12-18)

- **绑定后全自动刮削与原生海报推送（零新增权限）**：
  - 订阅 MovieClaw 非敏感领域事件 `LIBRARY_FILES_ADDED`（`ctx.on(LIBRARY_FILES_ADDED, ..., id="files-added")`），对已绑定且开启自动刮削的 `video` 库新入库文件做 3 秒防抖合并，自动触发后台增量刮削、旁车（`.nfo` / `-poster.jpg` / `-fanart.jpg`）写出及 `library.items.refresh-metadata` 推送至 MovieClaw 原生海报墙；
  - `SCHEDULED_TASKS` 的 `"auto-sync"` 改为 `default_enabled=True` 作为低频兜底巡检；`LibraryBindingConfig` 默认 `auto_scan_enabled=True`。
- **移除顶部突兀 `.toast-bar` 横幅**：所有常规操作结果统一记入运行日志（服务端持久化 + 前端即时同步），操作按钮原地提供 1.5s 轻量微反馈（如 `已保存 ✓`），接口报错时在表单行内显示红色短提示（`role="alert"`）。
- **独立「日志与记录」导航页**：顶部导航重组为 5 个视图（私密海报墙 · 媒体库与刮削 · 待处理队列 · 日志与记录 · 设置与别名），新增 `GET /logs` 接口，集中展示近期刮削任务表与可按级别（全部/信息/警告/错误）筛选的运行日志。
- **依据 Modern Web Guidance 重构「媒体库与刮削」与导航体验**：
  - 移除「去 MovieClaw 媒体库管理创建 ↗」按钮，聚焦多库绑定与刮削；
  - 已绑定库与可绑定库全面改为语义化响应式表格（容器查询 `@container (width < 720px)` 自动转堆叠卡片 + `data-label`）；
  - 每库行内采用原生 `<details>` + `<summary>` 折叠配置策略与维护操作（支持 `interpolate-size: allow-keywords` / `::details-content` 平滑展开，零弹窗）；
  - 顶栏采用单行滚动 `tablist` 与 3px 亮蓝底线指示当前页（WCAG 1.4.1）。

## v0.1.2 (2026-12-18)

- **移除插件内建库 & 最小权限瘦身**：移除 `library.create` 权限、`POST /libraries/create-video` 路由与建库表单，改为直达 `/library/manage` 引导；在「媒体库与刮削」页分组区分「已绑定库」与「可绑定库」，支持任意多个 `video` 库同时绑定，新增顶部「刮削全部已绑定库」（`POST /libraries/sync-all`）。
- **修复 MovieClaw 跳转路由**：全部媒体库跳转修正为 `/library/<id>`，作品详情新增 `/library/<id>/item/<item_id>`（在 MovieClaw 详情页打开 ↗），媒体库管理直达 `/library/manage`（全部带 `target="_top"`）。
- **根治 UI 滚动与加载卡顿**：
  - 去除滚动卡片与面板上的高开销多层 `backdrop-filter` 及整墙逐图 `filter: blur(18px)`，改用轻量通透暗色玻璃材质 + 零模糊隐私遮罩；
  - 海报墙新增 `content-visibility: auto`、`contain: layout style paint`、`loading="lazy" decoding="async"`、150ms 搜索防抖、48 张/批增量「加载更多」以及按当前激活 Tab 懒渲染；
  - 后端 `get_full_state()` 消除 3 倍重复 `storage.list_items()` IPC 读取，改用 `asyncio.gather` 单次并发批量加载与单次 `list_cached_names()` 替代逐作品 N+1 `exists` 查询；前端绑定/开关/设置改为局部刷新。
- **界面文案通俗化与布局整理**：将 MetaTube 连通性测试移至「设置与别名」页，所有操作按钮与开关文案优化为直观白话表达。

## v0.1.1 (2026-12-18)

- **修复 NAS Docker 降权启动 `PermissionError`**：彻底重构 `PrivateImageCache`（`mc_metatube_library/images.py`），移除所有同步直接磁盘 I/O（`Path.mkdir` / `write_bytes` / `read_bytes` / `os.replace` / `glob` / `unlink`），改为 100% 通过 MovieClaw 异步 `PLUGIN_FILES` IPC（`makedirs` / `open` / `rename` / `listdir` / `remove` / `exists`）操作插件私有图片缓存目录，消除安装启动阶段在降权子进程下的权限回滚问题。
- 新增 `tests/test_sandbox_io.py`：包含全模块 AST 静态直接磁盘 I/O 禁令审计与 `0o555` 只读目录降权隔离模拟防回归测试。

## v0.1.0 (2026-12-17)

- 初始发布 `mc-metatube-library` v0.1.0（适配 MovieClaw v0.53.0+，`runtime = "process"`）。
- 实现全规则番号提取器（标准有码/无横杠补全、FC2-PPV、Tokyo-Hot、Caribbeancom、一本道、Heyzo、特殊数字前缀、多碟 CD1/CD2、`-C`/`-UC` 标签与黑名单过滤）。
- 实现 MetaTube Server 异步客户端（Token 加密存储、连通性测试、搜索/详情/图片代理裁切与水印参数、`asyncio.Semaphore(1~8)` 并发控制与退避重试）。
- 支持本地 `video` 库旧 NFO 复用与独立旁车开关，以及 `cloud-115` 网盘库 `.movieclaw-cloud` 隐藏目录旁车直通 MovieClaw 原生海报墙（0 写入 115），缺本地根目录时自动诊断引导并优雅降级。
- 实现全分键 `PLUGIN_DATA` 存储（规避 64KB 单键上限）与 `PLUGIN_FILES` 私有图片缓存及 Pillow 2:3 裁切。
- 接入 MovieClaw `plugin-jobs` 后台任务中心与低频增量定时任务。
- 提供零构建透明毛玻璃单页侧栏 UI（私密海报墙、总览与库诊断、待处理与失败队列、设置与女优别名）。
