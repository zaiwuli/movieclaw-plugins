# MovieClaw MetaTube 影音刮削墙 (`mc-metatube-library`)

面向 **MovieClaw v0.53.0+** 的低权限沙箱插件（`runtime = "process"`、`sdk = "^1.1"`），零额外第三方 Python 依赖、零前端构建步骤。

## 核心特性

1. **统一对接 MovieClaw 原生 `kind="video"` 媒体库，绝不触碰视频本体**
   - 不做视频重命名、移动、硬链接/软链接或删除，彻底杜绝误删与保种中断风险。
2. **`cloud-115` 网盘库原生海报墙 & NFO（0 写入 115、0 `.strm`、0 CD2）**
   - 当 `cloud-115` `video` 库同时挂载了 **1 个空本地目录（`root_paths[0]`）+ `cloud_folders`** 时，MovieClaw 0.53.0 自动为网盘视频分配虚拟路径 `<root_paths[0]>/.movieclaw-cloud/<account_id>/<display_path>/<rel_path>`。
   - 插件经 `PLUGIN_FILES` (`library: rw`) 将 `<stem>.nfo`、`<stem>-poster.jpg`、`<stem>-fanart.jpg` 写入 `.movieclaw-cloud` 隐藏目录，并自动调用 `library.items.refresh-metadata`，点亮 Web / iOS / TV 原生海报墙、标题、演员、简介与系列合集。
   - 若纯网盘库未挂载空本地目录，插件自动识别并展示清晰引导卡片，同时优雅降级为仅写入插件侧栏私密海报墙与私有图片缓存。
3. **本地硬盘 / 挂载库旧 NFO 复用 + 独立旁车开关**
   - 优先读取同目录既有 MDCx / JavSP `.nfo` 与本地封面；可按库独立开关 `write_nfo` 与 `write_artwork`。
4. **全规则番号提取 + 可配置并发刮削（Aeterna 为主、MetaTube 兜底）**
   - 支持标准有码（`SSIS-001`、无横杠 `SSIS001` 自动补全）、`FC2-PPV`、`Tokyo-Hot`、`Caribbeancom`、一本道 `1pondo`、`Heyzo`、`10musume`、多碟 `CD1`/`CD2`/`Part1`、中字/无码/破解标签（`-C`/`-UC`）及严格黑名单防误识别。
   - 配置 Aeterna（地址 + API Key）后刮削先走 Aeterna：本地库并发查询，未命中/字段不全再联网串行补全（服务端单槽位，503 按 Retry-After 重试）；仍缺字段时 MetaTube 字段合并兜底（Aeterna 优先，仅补缺失）。未配置 Aeterna 时保持原 MetaTube 刮削。
   - 内置 `asyncio.Semaphore(concurrency)` 异步并发限流（默认 3，可调 1-8）、指数退避重试与失败冷却表，接入 MovieClaw `plugin-jobs` 后台任务中心。
5. **Aeterna 资源搜索（磁力展示）**
   - 「Aeterna 资源」页签按关键词/番号搜索磁力：插件内分页，站点/中字/无码/4K/免费筛选，做种/大小排序，封面按番号懒加载，一键复制磁力。精确番号搜不到时自动尝试去横杠变体与字母前缀过滤。
6. **侧栏私密海报墙 (「应用」→「MetaTube 影音刮削墙」)**
   - 每页加载 48 部，滚动到底部附近自动追加。筛选和搜索覆盖整个已绑定库，点击海报加载完整详情。按 Esc 或点击空白处可收起详情。
   - /state 只返回首屏和待处理数量。/works 支持 offset、limit（1–200）、include_facets 和 compact。/works/{work_id} 返回单部完整详情。/pending、/logs、/jobs 和 /aliases 在对应页面打开时加载。
   - 透明毛玻璃风格 + 独立高对比亮蓝 `--accent: #3b82f6`、零 `<dialog>` 弹窗、零 `position: fixed`；支持一键封面模糊遮罩、演员/厂牌/系列/中字/无码筛选、女优别名归一、单条裁切切换与重刮、直跳 MovieClaw 原生播放器。
7. **`PLUGIN_DATA` 全分键存储**
   - 按作用域与条目/作品独立分键（单键严格控制在 48KB 以内），彻底规避 MovieClaw `plugin_data.py` 64KB 单键上限；二进制封面存于 `PLUGIN_FILES` 私有目录。

## 重要配置提示

- **请保持 MovieClaw 媒体库的「生成缩略图 (`generate_thumbnails`)」为开启状态**：
  MovieClaw 0.53.0 中关闭 `generate_thumbnails` 会连本地 `<stem>-poster.jpg` 一并跳过；保持开启时，存在 `-poster.jpg` 会直接读取海报不抓帧，未刮到的 `cloud-115` 条目因本地无视频文件不会消耗 115 流量。
- **宿主机 `ffmpeg` 说明**：
  MovieClaw 原生海报转码（`ensure_local_assets`）依赖宿主机 `ffmpeg`（NAS Docker 官方镜像已内置；Linux / WSL2 裸机部署需自行安装 `ffmpeg`）。

## 权限声明（最小权限）

- `operations`: `library.list`, `library.get`, `library.items.list`, `library.items.get`, `library.items.refresh-metadata`, `library.metadata.refresh-library`, `library.scan.start`
- `paths`: `[{ path = "library", mode = "rw" }]`
- `network = true`
