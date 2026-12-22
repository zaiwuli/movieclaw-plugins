# MovieClaw MetaTube 刮削入库插件开发计划（`mc-metatube-library` · v2.2 定稿版）

> **独立目录**：`G:\Cindy项目\MovieClaw\mc-metatube-library\`（与 `cd2-115-sub` 严格隔离）  
> **目标宿主**：MovieClaw **v0.53.0+**（`runtime = "process"`, `sdk = "^1.1"`，普通低权限沙箱 `.mcplugin`）  
> **运行依赖**：**零额外第三方 Python 依赖**（仅使用 MovieClaw 运行时自带的 `fastapi`、`httpx`、`pydantic`、`pillow` 与 Python 标准库），**零前端构建步骤**。

---

## 1. 项目定位与目标边界

本插件以 **MovieClaw 原生 `kind="video"`（其他视频）媒体库** 为统一接入底座，同时原生支持 **NAS 本地 / 挂载硬盘库** 与 **`cloud-115` 网盘库**，完整打通「100% 不碰视频本体 + 并发 MetaTube 刮削 + `.movieclaw-cloud` 隐藏旁车直通 MovieClaw 原生海报墙 + 插件侧栏私密海报墙」闭环：

1. **`cloud-115` 网盘库 · `.movieclaw-cloud` 隐藏目录旁车模式（0 写入 115、0 `.strm`、0 CD2）**：
   - 经 MovieClaw 0.53.0 源码（`services/library/cloud.py:50-57`）核实：当一个 `kind="video"` 网盘库同时绑定了 **1 个空本地目录（`root_paths[0]`）+ `cloud_folders`** 时，MovieClaw 会自动为网盘视频分配虚拟路径：
     `<root_paths[0]>/.movieclaw-cloud/<account_id>/<display_path>/<rel_path>`。
   - MovieClaw 本地扫描器天然跳过 `.movieclaw-cloud` 隐藏目录，绝不会扫出重复条目；插件凭 `PLUGIN_FILES`（`paths = [{ path = "library", mode = "rw" }]`）可直接在本地创建目录并把 `<stem>.nfo`、`<stem>-poster.jpg`、`<stem>-fanart.jpg` 写入 `Path(file_path).parent`（即 `<root_paths[0]>/.movieclaw-cloud/.../`），**115 网盘侧严格 100% 只读、0 写入、0 额外风控**。
   - 写完旁车后调用 `library.items.refresh-metadata`（或整库 `library.metadata.refresh-library`）：MovieClaw 对 `video` 库本地条目跳过 TMDB，执行 `reread_local_nfo` + `ensure_local_assets`（两者均不要求视频本体存在于本地磁盘），直接点亮 Web / iOS / TV 原生 `video` 库的海报、背景图、中文标题、演员、简介与系列合集。
   - **缺本地根目录优雅降级**：若用户的 `cloud-115` 库未挂空本地目录，MovieClaw 会将 `file_path` 落到 `/.movieclaw-cloud/...`（不在 `library` 授权根下）。插件自动识别为 **`cloud_no_root`** 状态，绝不越权写入或报错崩溃，而是在界面展示清晰引导卡片（指引挂载 1 个空本地目录并重扫），同时优雅降级为仅写入插件私密海报墙与本地图片缓存。
2. **本地硬盘 / 挂载目录库模式（优先复用旧 NFO + 独立旁车开关）**：
   - 统一对接 MovieClaw 原生 `kind="video"` 库（支持一键调 `library.create` 建库）；
   - 默认优先复用视频旁已有的 MDCx / JavSP `.nfo` 与本地图片；
   - 提供按库独立的 **`write_nfo`**（`<stem>.nfo`）与 **`write_artwork`**（`<stem>-poster.jpg` / `<stem>-fanart.jpg`）开关，写完后调 `library.items.refresh-metadata` 即时同步至 MovieClaw 原生库。

### `generate_thumbnails` 与 `ffmpeg` 宿主机说明（已由源码核实）
- **必须保持 `generate_thumbnails = True`**：经 MovieClaw 0.53.0 源码（`services/library/thumbs.py:114`）核实，`ensure_local_assets` 会过滤掉 `generate_thumbnails = False` 的库，**关闭该开关会连本地 `<stem>-poster.jpg` / `<stem>-fanart.jpg` 一并跳过**，导致原生海报墙空白。
- 开启 `generate_thumbnails = True` 时，`build_thumbnail` 按「海报 sidecar → 横版 sidecar → 内嵌封面 → 抓帧」顺序执行：已写出 `-poster.jpg` 的条目直接读取海报不抓帧；未刮到的 `cloud-115` 条目因本地 `.movieclaw-cloud` 路径不存在真实视频文件，抓帧会立即失败返回 `None`，**不会消耗任何 115 流量**。
- **宿主机 `ffmpeg` 依赖**：MovieClaw `_transcode_image` 依赖宿主机 `ffmpeg` 将 `-poster.jpg` / `-fanart.jpg` 转码写入 `data/metadata/images/{id}/poster.jpg` 与 `backdrop.jpg`（NAS Docker 官方镜像已自带 `ffmpeg`；裸机/WSL2 环境需自行安装 `ffmpeg`）。

### V1 明确边界（不做项）
- ❌ **绝不触碰视频本体**：完全移除视频重命名、移动、硬链接、软链接、删除、空目录清理、命名模板引擎、撞名冲突队列、Dry-Run 移动计划表与回滚日志。
- ❌ **不做**常驻 `watchdog` 文件系统监听（使用低频定时增量同步 + 手动/后台任务触发统一覆盖本地库与网盘库）。
- ❌ **不直接请求 115 API**、不内置无头浏览器、不对网盘执行全量 `ffprobe` 或文件哈希。

---

## 2. 已锁定核心设计决策

| 决策维度 | v2.2 定稿方案 |
| :--- | :--- |
| 统一数据源 | 绑定 MovieClaw 原生 `kind="video"` 库（推荐 `exclude_from_home=True`、`access_mode="selected"` 仅管理员可见、**必须保持 `generate_thumbnails=True`**），经 `HOST_OPS` 的 `library.list` / `library.items.list` / `library.items.get` 拉取清单 |
| 库模式自动识别 | 三态识别：<br>1. `local`：`root_paths` 非空且无 `cloud_folders`（优先复用旧 NFO，按 `write_nfo`/`write_artwork` 写视频同目录旁车）<br>2. `cloud_hidden_sidecar`：`root_paths` 非空且含 `cloud_folders` 或 `.movieclaw-cloud` 路径（115 侧 100% 只读，经 `PLUGIN_FILES` 写 `<root_paths[0]>/.movieclaw-cloud/.../` 旁车并触发 `library.items.refresh-metadata`）<br>3. `cloud_no_root`：`root_paths` 为空且含 `cloud_folders`（优雅降级仅写插件私密海报墙，UI 明确提示挂 1 个空本地目录并重扫） |
| 并发刮削与限流 | `asyncio.Semaphore(concurrency)` 异步并发刮削（默认 `3`，支持 `1~8` 可调）+ 可选随机抖动 + 指数退避重试 + 失败冷却表，保护 MetaTube 上游限流 |
| 分键存储（防 64KB 上限） | MovieClaw `PLUGIN_DATA` 单键硬限制 `64KB`（`plugin_data.py:27`）。所有结构化数据采用 **按作用域分键存储**：`global` 存加密配置与最近日志、`libcfg:all` 存单库配置、`lib:<mc_library_id>` 按 `item_<mc_item_id>` 逐条存视频台账、`work:all` 按 `w_<work_id>` 逐部存作品元数据、`attempt:all` 按 `a_<code_hash>` 存失败/歧义冷却记录、`alias:all` 分片存女优别名表；二进制图片缓存落盘 `PLUGIN_FILES` 私有目录 `files.path("plugin", "images/...")` |
| 原生同步刷新 | 旁车写出后优先调用 `library.items.refresh-metadata(library_id, media_item_id)` 单条刷新（执行 `reread_local_nfo` + `ensure_local_assets`），并支持按库触发 `library.metadata.refresh-library` |
| 观看与隐私入口 | 插件侧栏 `/apps/mc-metatube-library` 提供专属私密海报墙（女优/厂牌/系列/中字/无码筛选、分卷 `CD1/CD2` 聚合、顶部一键封面模糊遮罩），点播直跳 MovieClaw 原生 `/play/{mc_item_id}`（带 `target="_top"`） |
| 封面裁剪与水印 | 支持 MetaTube 服务端 `/v1/images/primary` 与 `/v1/images/backdrop`（透传裁切比例 `ratio`、位置 `pos`、水印 `badge` 参数），并内置本地 Pillow 2:3 裁切兜底（单条可切右/中/左/原图，递增版本号实时刷新） |
| 权限与任务中心 | `runtime = "process"` 普通沙箱；最小权限声明 `HOST_OPS` 与 `PLUGIN_FILES`（`library: rw`）；后台刮削与刷新接入原生 `plugin-jobs` / `job-handlers`（支持实时进度与取消） |
| UI 硬红线 | 零 `<dialog>` 弹窗、零 `position: fixed` 悬浮条（全部页内毛玻璃卡片与 `position: sticky`）；透明毛玻璃 + 独立高对比亮蓝 `--accent: #3b82f6`（严禁绑定 `--mc-accent`）；用户可见文案统一写 `MovieClaw`（绝不写 `MC`） |

---

## 3. 总体架构与独立目录规划

### 架构视图

```mermaid
flowchart TB
  subgraph Host["MovieClaw 宿主 (v0.53.0+)"]
    Cloud115["cloud-115 插件 / 本地磁盘"]
    VideoLib["原生 video 媒体库 (library.items.list / refresh-metadata)"]
    HiddenSidecar[".movieclaw-cloud 隐藏目录 / 视频同目录旁车"]
    Assets["原生资产缓存 (ffmpeg 转码 poster.jpg / backdrop.jpg)"]
    Player["Web / iOS / TV 原生播放器 (/play/{id})"]
    Jobs["原生后台任务中心 (plugin-jobs)"]
    Data["PLUGIN_DATA 分键加密存储 (<64KB/key)"]
    Files["PLUGIN_FILES 授权沙箱 (library rw + plugin 私有图缓存)"]
  end

  subgraph Plugin["mc-metatube-library 插件 (runtime=process)"]
    Entry["__init__.py (FastAPI 路由 / plugin-jobs / 定时任务)"]
    Adapter["mc_adapter.py (HOST_OPS / PLUGIN_FILES / PLUGIN_DATA 适配)"]
    Storage["storage.py (分键存储管理器与 48KB 安全护栏)"]
    Parser["parser.py (全规则番号清洗与标签提取)"]
    NFO["nfo.py (MDCx/JavSP 读取 + MovieClaw local_sidecar NFO 写出)"]
    MTClient["metatube.py (MetaTube 异步客户端 / Semaphore 并发 / 重试)"]
    Images["images.py (MetaTube 图代理 + 白名单防 SSRF + Pillow 2:3 裁剪)"]
    Pipeline["pipeline.py (扫描诊断 / 并发刮削 / 旁车写出 / refresh-metadata)"]
    UI["web/index.html (零构建毛玻璃单页 4 视图)"]
  end

  subgraph External["外部元数据服务"]
    MT["MetaTube Server"]
  end

  Cloud115 --> VideoLib
  VideoLib --> Adapter
  UI --> Entry
  UI --> Player
  Entry --> Pipeline
  Entry --> Jobs
  Pipeline --> Adapter
  Pipeline --> Storage
  Pipeline --> Parser
  Pipeline --> NFO
  Pipeline --> MTClient
  Pipeline --> Images
  Storage --> Data
  Images --> Files
  Adapter --> Files
  Files --> HiddenSidecar
  HiddenSidecar --> VideoLib
  VideoLib --> Assets
  MTClient --> MT
```

### 独立代码目录规划

```text
G:\Cindy项目\MovieClaw\mc-metatube-library\
├── DEV_PLAN.md                   # 本开发计划文档（v2.2 定稿）
├── movieclaw-plugin.toml         # 插件清单：runtime=process、最小权限、事件、定时任务
├── store.json                    # 插件商店摘要元数据
├── README.md                     # 安装、配置、.movieclaw-cloud 与 generate_thumbnails 说明
├── CHANGELOG.md                  # 版本变更记录
├── pack_plugin.py                # 独立确定性打包脚本（输出到 dist/，不污染根目录）
├── mc_metatube_library\
│   ├── __init__.py               # 插件注册、FastAPI 路由、plugin-jobs 处理器与定时任务
│   ├── mc_adapter.py             # MovieClaw HOST_OPS / PLUGIN_FILES / PLUGIN_DATA 适配与诊断
│   ├── storage.py                # PLUGIN_DATA 分键存储层（每键严控 <48KB，杜绝 64KB 溢出）
│   ├── parser.py                 # 番号提取器（有码/FC2/Tokyo-Hot/加勒比/一本道/Heyzo/无横杠/分卷/标签/黑名单）
│   ├── nfo.py                    # MDCx/JavSP 兼容读取 + MovieClaw read_local_sidecar 全字段兼容写出
│   ├── metatube.py               # MetaTube 异步 HTTP 客户端（Token/连接测试/搜索/详情/图代理/限流重试）
│   ├── images.py                 # 图片下载白名单校验、私有缓存、MetaTube 裁切与 Pillow 2:3 裁切兜底
│   └── pipeline.py               # 库模式识别与诊断、失联保护、旧 NFO 复用、Semaphore 并发刮削、旁车与原生刷新
├── web\
│   ├── index.html                # 零构建单文件毛玻璃 UI（海报墙 / 总览与诊断 / 待处理与失败 / 设置）
│   ├── icon.svg                  # 单色线条侧栏图标（purpose: monochrome）
│   └── manifest.webmanifest      # 侧栏入口声明
├── tests\
│   ├── test_parser.py            # 番号提取、多规则、分卷、标签与黑名单测试
│   ├── test_nfo.py               # 旧 NFO 复用读取与 MovieClaw NFO 写出对齐测试
│   ├── test_storage.py           # 分键存储与 64KB 极限压测
│   └── test_pipeline.py          # 并发刮削、本地库、.movieclaw-cloud 旁车、无本地根降级、失联保护与 UI 红线断言
└── dist\                         # 打包产物（不提交源码时独立输出）
    ├── mc-metatube-library-0.1.0.mcplugin
    └── mc-metatube-library-v0.1.0-source.zip
```

---

## 4. MovieClaw 0.53.0 宿主契约清单（源码逐项核实）

### `movieclaw-plugin.toml` 核心声明
- `id = "mc-metatube-library"`, `version = "0.1.0"`, `entry = "mc_metatube_library"`, `runtime = "process"`, `sdk = "^1.1"`
- **`[requires]`**：
  - `host-ops = "^1.0"`
  - `plugin-data = "^1.0"`
  - `plugin-files = "^1.0"`
  - `plugin-routes = "^1.0"`
  - `plugin-jobs = "^1.0"`
  - `job-handlers = "^1.2"`
  - `scheduled-tasks = "^1.1"`
- **`[permissions]`**：
  - `operations`（全部非危险操作，最小权限）：
    - `library.list`
    - `library.get`
    - `library.create`
    - `library.items.list`
    - `library.items.get`
    - `library.items.refresh-metadata`
    - `library.metadata.refresh-library`
    - `library.scan.start`
  - `paths = [{ path = "library", mode = "rw" }]`（经 MovieClaw 宿主 `realpath` 校验，仅允许读写已授权媒体库根目录下路径，含 `<root_paths[0]>/.movieclaw-cloud/.../`）
  - `network = true`（访问 MetaTube Server 与白名单图片源）

### NFO 与美术图命名对齐（100% 匹配 MovieClaw 0.53.0）
- 依据 `services/library/nfo.py:613-663`（`read_local_sidecar`）写出 `<stem>.nfo`：
  - `<title>`、`<sorttitle>`、`<originaltitle>`、`<plot>`、`<year>`、`<premiered>`、`<runtime>`、`<rating>`、`<genre>`、`<tag>`、`<studio>`、`<director>`、`<set><name>`、`<actor><name>/<role>/<thumb>`、`<num>`（番号兼容扩展）
- 依据 `services/library/artwork.py` 与 `thumbs.py:185-193` 写出美术图：
  - 主图海报：`<stem>-poster.jpg`
  - 背景图：`<stem>-fanart.jpg`
  - 分卷 `CD1`/`CD2` 各自写出同名旁车，标题自动附加 `[CD1]`/`[CD2]`。

---

## 5. 分键数据模型（`PLUGIN_DATA` + `PLUGIN_FILES`）

所有 `PLUGIN_DATA` 写入均经 `storage.py` 强制校验 UTF-8 JSON 字节数 `<= 48KB`（MovieClaw 硬限 `64KB`）：

| Scope | Key 模式 | 存储内容 | 单键大小保障 |
| :--- | :--- | :--- | :--- |
| `global` | `settings_v1` (`secret=True`) | MetaTube URL、Token（加密）、超时、并发数（默认 3，1-8）、抖动延迟、水印/裁切参数、代理、图床白名单、默认模糊遮罩 | ~1-3 KB |
| `global` | `run_logs_v1` | 最近 80 条结构化运行日志 | 硬裁 <= 32 KB |
| `global` | `last_jobs_v1` | 最近 20 条刮削/刷新任务摘要 | 硬裁 <= 16 KB |
| `libcfg:all` | `cfg_<mc_library_id>` | 单库绑定配置（`source_mode`、`reuse_local_nfo`、`write_nfo`、`write_artwork`、`skip_scraped`、`auto_scan_enabled`、`scan_interval_min`、`blur_cover`、`last_sync_at`） | ~0.5 KB |
| `lib:<mc_library_id>` | `item_<mc_item_id>` | 视频条目台账（`mc_item_id`、`mc_file_id`、`file_path`、`filename`、`size_bytes`、`raw_code`、`norm_code`、`part_index`、`has_csub`、`is_uncensored`、`status`、`work_id`、`sidecar_written`、`missing_streak`、`last_seen_at`） | ~1-2 KB |
| `work:all` | `w_<safe_work_id>` | 作品完整元数据（番号、标题、原名、发行日、年份、时长、评分、片商、厂牌、系列、简介、分类、演员、来源、锁定字段、裁剪模式、图片缓存版本 `image_version`、`revision`） | 硬裁 <= 36 KB |
| `attempt:all` | `a_<safe_norm_code>` | 失败重试与多候选歧义记录（状态、错误类型、候选列表最多 10 条、尝试时间、下次重试时间） | 硬裁 <= 24 KB |
| `alias:all` | `shard_<n>` | 女优别名归一表分片（每片 <= 200 条） | 硬裁 <= 32 KB |
| `PLUGIN_FILES` | `files.path("plugin", "images/<work_id>_poster_v<n>.jpg")` | 二进制海报 / 背景图本地缓存 | 独立文件，不占 `PLUGIN_DATA` |

---

## 6. 核心业务流水线

1. **库模式识别与诊断**：
   - 读取 `library.list` + `library.get(library_id)` 检查 `kind == "video"`、`root_paths`、`cloud_folders`、`generate_thumbnails`：
   - 诊断输出清晰状态标签：
     - `ready_native`（本地库或已挂空本地目录的 `cloud-115` 库，且 `generate_thumbnails=True` → 原生海报墙就绪）
     - `warn_thumbnails_off`（`generate_thumbnails=False` → 明确警告会跳过 `-poster.jpg`，引导在 MovieClaw 媒体库设置中开启）
     - `degraded_cloud_no_root`（纯网盘库缺少空本地目录 → 提示挂 1 个空本地目录并重扫，自动降级为仅插件私密海报墙）
2. **同步库清单 & 失联保护**：
   - 分页调 `library.items.list(library_id=..., limit=200, offset=...)`，并对新增/待核对条目调 `library.items.get` 拿到完整 `files[0].file_path`、`file_name`、`size_bytes`、`cloud` 信息；
   - 整库接口异常或已有台账但返回空列表时中止本轮不推进 `missing_streak`；单个条目连续消失 `>= 3` 次标 `missing`。
3. **番号提取（`parser.py`）**：
   - 清洗路径/广告站点前缀/域名/分辨率/编码噪音；提取 `-C`/`-UC`/中字/无码/破解与分卷 `CD1`/`CD2`/`Part1`/`-A`/`-B` 标签；
   - 依次匹配：**FC2-PPV → Tokyo-Hot → Caribbeancom → 一本道 (`1pondo`) → Heyzo → 10musume/Pacopacomama → 通用有码 (`ABC-123` / 无横杠自动补横杠 `SSIS001 -> SSIS-001`)**，结合黑名单过滤 `1080P`/`X264`/`HEVC`/`H265`/`MP4`/`MKV`/`AVC` 等误识别；
   - 无法提取的散片标记 `needs_manual` 进入待处理队列，不发无效请求。
4. **本地旧 NFO 复用 + 异步并发刮削（`asyncio.Semaphore(concurrency)`）**：
   - `local` 库（及已有旁车的 `.movieclaw-cloud` 目录）开启 `reuse_local_nfo` 时优先经 `PLUGIN_FILES` 读 `<stem>.nfo` 入账；
   - 开启 `skip_scraped` 时跳过已成功刮削条目（手动强制重刮除外）；
   - 未命中本地 NFO 的条目按 `asyncio.Semaphore(concurrency)`（默认 3，可调 1-8）并发调 MetaTube：搜索 → 单一精确匹配直接拉详情，多候选且无精确番号匹配时标 `ambiguous` 进待处理队列；异常走指数退避 + 冷却记录进失败队列。
5. **图片缓存与裁剪（`images.py`）**：
   - 优先支持 MetaTube `/v1/images/primary` 与 `/v1/images/backdrop`（透传裁切/水印参数）；失败或切本地裁切模式时经域名白名单校验拉取原图并用 Pillow 按 `right`/`center`/`left`/`none` 裁切生成 2:3 竖版海报，显式释放图像句柄。
6. **旁车写出 & MovieClaw 原生刷新**：
   - `local` 与 `cloud_hidden_sidecar` 库按 `write_nfo` / `write_artwork` 开关，经 `PLUGIN_FILES` 创建目录（`files.makedirs(parent)`，覆盖 `.movieclaw-cloud/...` 尚不存在的子目录）并写出 `<stem>.nfo`、`<stem>-poster.jpg`、`<stem>-fanart.jpg`；
   - 写出完成后调用 `library.items.refresh-metadata(library_id, media_item_id)` 通知 MovieClaw 立即执行 `reread_local_nfo` + `ensure_local_assets`，更新原生标题、演员、简介与原生海报/背景图资产；
   - `cloud_no_root` 库严格跳过旁车写入，仅保留插件私有缓存。

---

## 7. 侧栏管理页设计（`/apps/mc-metatube-library`，4 视图）

严格遵守 UI 硬红线：**零 `<dialog>` 弹窗、零 `position: fixed` 悬浮条（通知横幅与工具栏均用 `position: sticky` 或页内流式布局）、透明毛玻璃 + 独立高对比亮蓝 `--accent: #3b82f6`（严禁绑定 `--mc-accent`）、所有文案统一写 `MovieClaw`**。

1. **私密海报墙**：一键封面模糊遮罩、番号/标题检索、库切换、女优/厂牌/系列/中字/无码筛选、分卷聚合卡片、点击页内展开毛玻璃详情卡片（直跳 MovieClaw `/play/{id}` `target="_top"`、切换裁切区、单条重刮/手动改番号、字段锁定、补写旁车）。
2. **总览与库诊断**：MetaTube 连通性诊断、绑定库状态卡片（清晰展示「原生海报就绪 / `generate_thumbnails` 未开启 / 缺少空本地目录（已降级）」诊断徽标与指引）、一键绑定或创建 `video` 库、一键启动后台刮削任务（实时进度条与取消按钮）、整库原生刷新、运行日志。
3. **待处理与失败队列**：无番号（`needs_manual`）、多候选歧义（`ambiguous`）、刮削失败（`failed`）条目，支持行内输入番号立即重刮、候选一键选定、批量失败重试与忽略。
4. **设置与女优别名**：MetaTube 地址、Token（加密保存脱敏显示）、并发数（1-8）、超时、重试退避、水印/裁切参数、代理、图床白名单、默认模糊开关、单库策略开关与女优别名归一表。

---

## 8. 交付与验收清单

- [x] `DEV_PLAN.md` 升级至 v2.2（合入 `.movieclaw-cloud` 隐藏旁车方案、`generate_thumbnails=True` 与 `ffmpeg` 说明、分键存储与并发设计）
- [x] 完成全部后端模块、前端单页与独立打包脚本
- [x] `py_compile` 全部 `.py`、Node.js 校验前端 `<script>` 语法、MovieClaw 官方 `check_plugin.py` 0 error
- [x] 完整 `pytest` 单元测试全部通过（35/35：番号解析、并发刮削、旧 NFO 复用、`.movieclaw-cloud` 写入、无本地根降级、分键存储 64KB 压测、UI 硬红线断言）
- [x] WSL2 MovieClaw 0.53.0 真机端到端实测通过：
  - 场景 A：本地 `video` 库刮削 + 旁车 + `refresh-metadata` 原生 DB & 海报/背景图生成
  - 场景 B：`cloud-115` `.movieclaw-cloud`（`local_bytes=0` 无真实视频文件）刮削 + 隐藏目录旁车 + `refresh-metadata` 原生 DB & 海报/背景图生成
  - 场景 C：缺本地根目录纯网盘库优雅降级 + 引导提示 + 私密海报墙正常
  - 场景 D：侧栏 iframe 前端页面 200 渲染、0 JS 报错、透明毛玻璃与亮蓝 `--accent` 合规
- [x] 清理全部临时测试库与 Mock 进程，保留 `mc-metatube-library` v0.1.0 与 `cd2-115-sub` v0.2.0 干净启用状态

---

## 9. Kura 资料库对接（v0.2.0 · 2026-12-22 定稿，KuraBOT 实测确认）

> 目标：插件新增独立页签「Kura 资料库」，从 Kura 藏经阁（后端 PostgreSQL `article` 表）选片，一键推送下载。Kura 后端跑本机 Windows `0.0.0.0:8001`，局域网 `192.168.9.107:8001`（插件在 WSL2/NAS Docker 内必须用该 IP，禁用 `127.0.0.1`）。

### 9.1 接口契约（已实测）

| 用途 | 接口 | 说明 |
| :--- | :--- | :--- |
| 读列表 | `POST /api/v1/articles/search` | body `ArticleQuery`（`website`/`keyword`/`section`/`category`/`date_range`/`page`/`page_size`）；items 为 Article 全字段 + 动态 `in_stock`（有 download_log）、`in_library`、`img_list`；`magnet` 为 ARRAY，数量 = `len(magnet)` |
| 推送下载 | `GET /api/v1/articles/download/manul?article_id=<id>&downloader=<Downloader>&save_path=<模板>` | 默认 `downloader=clouddrive`（CD2）、`save_path='{section}/{category}'`；后端 `convert_save_path` 自动展开 `{section}/{category}/{publish_date}/{current_date}`，插件不展开 |
| 鉴权 | Header `X-API-Key` | 已建 key 名称 `kura-movieclaw`（值填设置即可，`secret=True` 加密存）；插件请求必须直连/把 Kura IP 加进 `NO_PROXY`，避免走 `HTTP_PROXY` 导致 502 |

### 9.2 插件侧设计

- **新模块 `kura.py`**：异步客户端（`search_articles` / `push_download` / `test_connection`），`httpx` + `trust_env=False` 直连；超时/重试沿用全局设置风格；`network = true` 已声明，无需新增权限。
- **设置扩展**（`settings_v1`）：`kura_base_url`（默认 `http://192.168.9.107:8001`）、`kura_api_key`（加密）、`kura_downloader`（默认 `clouddrive`）、`kura_save_path`（默认 `{section}/{category}`）、`kura_page_size`（默认 48）。
- **新页签「Kura 资料库」**（第 6 个 tab，置于海报墙之后）：服务端分页列表（封面 `img_list` 首图、标题、番号 `match_number`、网站 `website`、分区/分类、大小 `size` MiB、磁力数、发布日期、`in_stock` 已下载徽标）；关键词搜索 + 网站/分区/分类筛选（`GET /api/v1/articles/categories`）；每条「推送下载」按钮，推送成功即本地标记已下发（不二次确认、重复点重复下发，符合 Kura 无进度/无任务 ID 的现状）；无 `<dialog>` / `position: fixed`，沿用毛玻璃 + 亮蓝 `--accent`。
- **不做**：不轮询进度（Kura 只有「已下发」）、不改 Kura 规则、不新增 `download/link` 接口（手动磁力场景后续再议）。
- **验收**：`pytest` 补 `test_kura.py`（search 参数拼装、manul URL 拼装、直连不走代理、in_stock 映射）；本机 WSL2 MovieClaw 0.53.0 真机实测：设置填 Key → 搜索出藏经阁条目 → 推送 CD2 成功且 Kura `download_log` 出现记录；打包 `v0.2.0`，`cd2-115-sub` 不动。
