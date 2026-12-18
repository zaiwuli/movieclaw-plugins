## 0.2.0 - 2026-12-17
- **根治自动分库错配与零下载器路由**：
  - 优先调用 MovieClaw 原生 `subscriptions.preview-download-routing` 按唯一 `tmdb_id` 计算目标媒体库、收藏范围命中状态（`route_matched`）、路由理由（`route_reason`）与标准目录名（`entry_dir`），在零下载器（纯 CD2）环境下也能稳定分库。
  - 修复 `dl.resolve-target` 回退保护（拒绝不同 `tmdb_id` 错配，绝不盲取候选首位），并将最终兜底顺序收紧为 `is_default=True` → 无 `match_rules` 同类型库 → 同类型库。
  - 修复 `PUT /subscriptions/{sub_id}` 切回自动分库（`library_id: null`）即时重算、优先选取 `cloud_folders` 中 `is_primary=True` 并兼容 `primary_root`、复用 `entry_dir` 对齐 MovieClaw 命名模板、修复详情面板集数显示为 `"ES01E01"` 的 bug。
  - 新增 `POST /preview-route` 实时路径预演接口，并在新建订阅栏（`#dock`）与内联详情面板（`#subDetailPanel`）实时展示「目标库 + 路由徽标 + 最终 CD2 落盘路径 + 映射/挂载标红预警」。
- **同名动漫 / 真人剧防串片（4 道防线）**：
  - `/search-title` 与海报墙自动标注 `动漫` / `剧集` / `电影` 与 `同名注意区分` 提示，订阅持久化 `is_anime`、`has_homonym_conflict`、`include_keywords`、`exclude_keywords`。
  - 后台追更串联 4 道防线：① 年份偏差 >1 年强校验；② 动漫 ↔ 真人双向特征词互斥；③ 转存前拉取 115 `share/snap` 真实文件列表复核防标题欺诈；④ 包含/排除关键词与同名模糊资源拦截，并输出结构化跳过统计 `last_stats` 到详情面板。
- **`/deliver` 置信度门控与内联「待确认收件箱」（方案 A）**：
  - 修复 `/deliver` 误调不存在的 `media.search` 问题，改用 `search.titles` 字典传参；升级统一片名清洗引擎（保护《2012》《1917》《银翼杀手 2049》片名内年份、过滤虚假《频道名》、中英别名拆解、纯 115 链接免 Cookie `share/snap` 反推、多部合集包拦截）。
  - 同名歧义（如动漫 vs 真人剧）、低置信度或合集包绝不静默入库，直接落入内联毛玻璃「待确认收件箱」（`GET /inbox`、`POST /inbox/{id}/confirm`、`DELETE /inbox/{id}`）并触发 `cd2-115-sub.pending` 通知。
- **多季隔离、实盘查重、可选洗版与存储/TG 健壮性（P1）**：
  - 剧集订阅默认强隔离其他季（`allow_multi_season=False`），开启多季开关后按每个视频解析出的真实季号动态分入 `Season 01 / Season 02 / ...`。
  - 入库前扫描 CD2 目标目录实盘查重、默认过滤 S00/OVA/SP 特别篇、支持单轮转存配额限流 `max_transfer_per_sync` 与 `#code` 提取码格式；新增轻量纯 Python 规格打分与可选 `best_version` 洗版（默认关闭，先搬新再安全删旧）。
  - `PLUGIN_DATA` 拆分为订阅分键（`sub_<id>`）与 TG 分频道键（`tg_ch_<ch>`），自动平滑迁移旧版 `subscriptions_v1` / `tg_cache_v1`，彻底消除 64KB 单键溢出与并发覆盖风险。
  - TG 频道支持 4 级自动抓中文名（7 天缓存 TTL）+ 三层优先级保护手动备注（`用户名=自定义中文名`），新增 `POST /settings/test-tg` 一键测速。

## 0.1.23
- 定位并根治自动分库仍落入「欧美动漫」的问题：MovieClaw `search.titles` 返回的字段为 `external_id` 与 `release_year`（而非 `tmdb_id` / `year`），导致之前提交订阅时 `tmdb_id` 与 `year` 为空、`dl.resolve-target` 返回 `ambiguous` 而回退到第一个剧集库。
- 现已在 `/search-title` 与前端自动映射 `external_id → tmdb_id`、`release_year → year`，并在 `resolve_auto_library_id` 中支持 `ambiguous` 候选项自动二次确认，确保精确命中 MovieClaw 媒体库收藏范围规则。

## 0.1.22
- 新增 `GET /search-resources` 聚合搜索接口：在「搜片 / 链接订阅」点击搜索时，立即并行检索并先在页面上方内联展示 **PanSou + TG 频道** 片源结果（支持按来源筛选、复制、一键转存此链、搜 TG 全历史），下方展示 TMDB 匹配海报。
- 彻底移除底部 `position: fixed` 悬浮确认条弹窗：点选海报后的订阅配置面板改为页面内联毛玻璃卡片展示（无弹窗、不遮挡画面）。

## 0.1.21
- 修正「TG 资源」点击交互逻辑：点「订阅」直接进入「搜片自动追更（PanSou + TG）」按片名跨链接追更；点「转存」才进入粘贴 115 分享/磁力/电驴单次转存模式。
- 修正「搜片自动追更」点选剧集海报时的默认选项：默认走「按片名自动追更不同链接」，不再自动锁死第一条 TG 单链接。
- 重写片名自动清洗（`extractCleanTitle`）：过滤开头表情（如 `🎬`）、`#标签`、`【分类】`、`名称：` 前缀与分辨率/季集后缀，优先提取 `《片名》`，标题缺失时自动从 `ed2k` / `magnet` 文件名兜底解析。

## 0.1.20
- 订阅详情页与新建订阅底部栏中的限定 TG 频道按钮统一改用中文频道名称显示（与「TG 资源」页一致，鼠标悬停可看原始 `@用户名`）。

## 0.1.19
- 修复自动分库错配问题（例如国产动漫被分进第一个剧集库「欧美动漫」）：不再简单取 `library.list` 里第一个同类型媒体库，改为调用 MovieClaw 原生 `dl.resolve-target` 按媒体库「收藏范围」规则（地区/类型/动漫等）自动路由分库；创建订阅与执行入库时均生效。

## 0.1.18
- 新增「我的订阅」海报点击展开内联详情与编辑面板（无弹窗毛玻璃风格）：可查看已入库集数/文件、上次检查与最近入库时间、已尝试链接数与异常详情。
- 新增 `PUT /subscriptions/{sub_id}` 接口，支持直接修改追更模式、状态（追更中/暂停/已完成）、目标媒体库、季号、总集数、关键词、限定 TG 频道及分享链接/提取码。

## 0.1.17
- 修复 `cd2_115_sub.py` 缺少 `qr_115_start` / `qr_115_status` / `qr_115_finish` / `receive_115_share_via_cookie` 导入导致扫码与 Cookie 转存报错 `name '...' is not defined` 的问题。

## 0.1.16
- 修复透明毛玻璃背景下强调色偏淡的问题：不再将主强调色绑定到 MovieClaw 银色主题的浅银 `--mc-accent`（`#cdd6e6`），恢复高对比度亮蓝主按钮、顶部当前 Tab 高亮与选中态边框。

## 0.1.15
- 新增「设置 → 115 扫码登录」（可选微信小程序/支付宝小程序/电视/网页/安卓轻端/鸿蒙端，避免与其他工具互踢），手机 115 App 扫码确认后自动获取并加密保存 115 Cookie。

## 0.1.14
- 新增 `POST /deliver`（`plugins.cd2-115-sub.deliver` / `mclaw plugins cd2-115-sub deliver`）：支持 MovieClaw TG Bot、AI 助手或其他插件直接投递任意文本/链接，自动识别 115 分享（含提取码）、磁力（`magnet:`）与电驴（`ed2k://`），自动提取片名匹配 TMDB 并立即转存/离线入库。

## 0.1.13
- 新增可选「115 Cookie」配置（加密存储、前端脱敏）：当 CD2 使用 `/115open` 挂载时，自动接管 115 分享链接转存（`share/snap` + `share/receive`），其余重命名、移动、清理与磁力/电驴离线继续走 CD2 `/115open`。
- 解码 CD2 gRPC 报错中的 URL 编码字符（如 `%20`），未填 Cookie 时给出清晰中文指引。

## 0.1.12
- 「TG 资源」页复刻聚合搜索样式：顶部搜索框 + 频道下拉筛选 + 上次/下次更新时间，下方按频道折叠面板展示（含中文频道名与消息计数），点击展开或搜索时自动展开横向海报信息卡片墙。

## 0.1.11
- 适配 MovieClaw 透明玻璃背景与 `--mc-*` 主题变量，背景壁纸可与 PT 岛一样自然透出。
- TG 频道抓取新增封面图提取，并通过白名单图片代理接口 `/tg/image` 走独立代理加载，避免国内浏览器裂图；旧缓存首次同步自动回填封面图。
- 「TG 资源」页升级为横向海报卡片网格（左 2:3 封面图 + 右侧标题/频道/时间/链接信息 + 复制/订阅/转存快捷按钮）。

## 0.1.10
- 接入 TG 频道全历史实时搜索（`t.me/s/<频道>?q=<关键词>`）：「搜片」点海报本地未命中时自动查频道历史，「TG 资源」回车或点「搜频道历史」查全历史，后台订阅轮询本地无命中时同步补查历史。
- 修正「TG 独立代理地址」配置说明，明确第三方插件无法读取 MovieClaw 系统网络代理。

# Changelog

## 0.1.9 - 2026-12-17
- 界面与配置文案中的 `MC` 统一改为 `MovieClaw`，并补充 MovieClaw 系统代理勾选说明。

## 0.1.8 - 2026-12-17
- 内置 5 个精简稳妥的 115 TG 公开频道（`GWEB115Push` / `dianying4k` / `vip115hot` / `QukanMovie` / `Channel_Shares_115`），同步改为 4 路并发拉取；「TG 资源」页新增分频道筛选标签与各频道计数。

## 0.1.7 - 2026-12-17
- 修复含空格文件名导致 `ed2k://` 链接被截断的问题（实测适配 `GWEB115Push`），并支持提取 `<a href>` 隐藏链接。
- 新增「TG 代理地址」独立配置项，并在「TG 资源」页直接显示同步失败原因（不再静默返回 0 条）。

## 0.1.6 - 2026-12-17
- 选中海报后自动检索本地 TG 缓存：命中时可直接挑选具体资源一键转存/追更，未命中或想蹲更新时可按频道指定追更来源。

## 0.1.5 - 2026-12-17
- 新增 TG 公开频道本地增量缓存（每轮定时轮询自动更新一次，所有订阅直接命中本地缓存免重复抓取），并新增「TG 资源」页签支持搜索、手动同步与一键带入转存/追更。

## 0.1.4 - 2026-12-17
- 重写前端界面：彻底移除弹窗，改为全宽页内标签切换（我的订阅 / 搜片与链接订阅 / 设置），采用官方同款大尺寸 2:3 海报墙与底部悬浮确认栏。
- `CD2Client` 增加 `trust_env=False`，避免容器全局代理拦截局域网 CD2 地址。

## 0.1.3 - 2026-12-17
- 将 `LandedEvent` / `ErrorEvent` 改为冻结 Pydantic 模型（`ConfigDict(frozen=True)`），并通过真实 `movieclaw_sdk.runner` 沙箱实跑验证。

## 0.1.2 - 2026-12-17
- 将事件载荷 `LandedEvent` 与 `ErrorEvent` 改为 `@dataclass(frozen=True)` 以满足 MovieClaw 不可变事件契约。

## 0.1.1 - 2026-12-17
- 修复独立进程模式下 `PLUGIN_EVENTS` 调用 `scoped()` 导致的启动失败，改为官方 `register()` + `publish()` 接口。

## 0.1.0 - 2026-12-16
- 首个可用版本：零第三方依赖（基于 `httpx` 直连 CloudDrive2 gRPC-Web API + Bearer Token）。
- 支持 PanSou API 搜索、Telegram 公开频道（`t.me/s/`）历史搜索与增量轮询、115 单分享链接 `share/snap` 预检与增量追更。
- 支持云端暂存、广告/压缩包过滤、剧集/电影自动改名、`MoveFile(Skip)` 安全归档、白名单路径清理与 MovieClaw 定向目录扫描。
- 内置侧边栏海报墙 WebUI（搜索订阅 / 粘贴链接双模式 + 设置页）。
