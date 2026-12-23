# Changelog

## v0.2.4

- 重设计 `web/icon.svg` 为 24×24 `currentColor` 单色线稿图标（云朵 + 循环追更箭头），修复侧边栏单色图标不显示的问题；保留根目录彩色 `icon.svg` 作为商店卡片图标。

## 0.2.3

- 新增 `resilience.py`：Telegram 单频道 429（15 分钟）/ 5xx（3 分钟）冷却熔断与旧缓存优雅降级，避免持续触发限流拉黑 IP。
- 新增 115 目录级剪枝（`walk_files` 与 `add_shared_link`），自动跳过 `Extras / SP / Featurettes / 花絮 / 特典 / 预告片` 等非正片子目录，节省 115 API 配额并防止蓝光花絮误入库。

## 0.2.2

- `native_entry.py` 热重载时清理本插件缓存的同目录子模块，升级后无需重启 MovieClaw 即可生效。
- 原生站点 `search()` 默认改为 `live=False`（PanSou 实时 + TG 本地缓存，空缓存自动回退 live），降低搜索延迟并避免 TG 限流。
- `_spawn_deliver()` 增加进行中 `info_hash` 防抖锁，连点下载时返回 `already_exists=True`，避免重复转存。

## 0.2.1

- 修复 `native_entry.py` 导入路径错误（改用 `movieclaw_api.plugins.keys` / `movieclaw_scheduler` / `movieclaw_sdk.events` / `movieclaw_sdk.ops`），解决宿主报错找不到插件入口的问题。
- 修复 `sites/sub_115.yaml` 中 `custom_class` 缺少插件 ID 前缀的问题（改为 `sub-115:sub_115`），确保原生虚拟站点能正常出现在站点列表。

## 0.2.0

- 切换为 `runtime = "inline"`，零改动 MovieClaw 源码实现全端原生入口（Web / iOS / Android / HarmonyOS / TV）。
- 注册原生虚拟站点 `sub-115`（聚合 PanSou + Telegram 群），在原生推荐页 → 资源搜索直接可用。
- 注册 `sub-115 (115 转存)` 下载器适配器与 `dl.downloader.select` 自动分流钩子，点击即异步转存到 115、云端整理入库并触发定向扫库，不干扰默认 qBittorrent。

## 0.1.0 (2026-12-18)

- 从 `cd2-115-sub` 重构为独立插件 `sub-115`，完全移除 CloudDrive2（proto3/gRPC-Web、CD2 地址/Token、跨挂载检查）。
- 新增纯 `httpx` 实现的 `client_115.py`：直连 115 Cookie WebAPI，支持路径↔CID 缓存、目录创建、递归扫描、分享转存、离线任务提交/轮询、批量改名、同名洗版覆盖移动与安全删除护栏。
- 新增 115 Cookie 有效性检查机制：
  - `POST /settings/test-115` 手动检测 Cookie 与暂存目录状态；
  - 扫码确认后自动校验并更新 `cookie_status_v1`；
  - 定时轮询 `poll_all` 前置预检，失效时立即熔断本轮轮询并去重推送 `sub-115.error` 通知；
  - 运行中捕获 HTTP 401/403 或 `errno=99/990001` 实时标记失效；
  - 前端顶部状态条与设置页内联显示 Cookie 状态，失效时一键引导重新扫码。
