"""sub-115 v0.2.3 inline 入口：热重载清缓存 + TG 限流冷却 + 115 目录剪枝 + 原生全端桥接。"""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any, Dict

_PLUGIN_DIR = str(Path(__file__).resolve().parent)
if _PLUGIN_DIR not in sys.path:
    sys.path.insert(0, _PLUGIN_DIR)
# Clear cached sibling modules belonging to this plugin so hot-reload uses new code
for _mod in ("sub_115", "native_bridge", "resilience", "sources", "client_115"):
    _loaded = sys.modules.get(_mod)
    _file = getattr(_loaded, "__file__", "") or ""
    if _loaded is not None and _file.startswith(_PLUGIN_DIR):
        sys.modules.pop(_mod, None)

import httpx

import client_115 as _client_115
import sources as _sources
import sub_115 as _core
from native_bridge import register_native_bridge
from resilience import install_resilience

install_resilience(_sources, _core, _client_115.Client115)

PLUGIN_ID = _core.PLUGIN_ID
VERSION = "0.2.3"
_core.VERSION = VERSION

try:
    from movieclaw_api.plugins.keys import PLUGIN_DATA, PLUGIN_ROUTES
    from movieclaw_scheduler import SCHEDULED_TASKS, TaskDefinition, TriggerType
    from movieclaw_sdk import Context, net, plugin
    from movieclaw_sdk.events import PLUGIN_EVENTS
    from movieclaw_sdk.ops import HOST_OPS
except ImportError:  # Local unit-test environment without MovieClaw host
    plugin = None  # type: ignore[assignment]


if plugin is not None:

    @plugin(
        PLUGIN_ID,
        title="115 云盘追更订阅",
        inject=(PLUGIN_DATA, HOST_OPS, PLUGIN_ROUTES, PLUGIN_EVENTS),
        requires={
            "site-classes": "^1.0",
            "site-data-packs": "^1.0",
            "downloader-adapters": "^1.0",
        },
        permissions=(
            "search.titles",
            "discover.get-title-details",
            "subscriptions.preview-download-routing",
            "dl.resolve-target",
            "library.list",
            "library.scan.start",
        ),
    )
    async def apply(ctx: Context) -> None:
        store = ctx.use(PLUGIN_DATA).scoped(ctx)
        ops = await ctx.use(HOST_OPS).client(ctx)
        routes = ctx.use(PLUGIN_ROUTES)
        publisher = None
        try:
            publisher = await ctx.use(PLUGIN_EVENTS).register(
                ctx, _core.EVENT_LANDED, _core.EVENT_ERROR, _core.EVENT_PENDING
            )
        except ValueError as exc:
            if "已经登记过" not in str(exc):
                raise

        transport = net.http_transport(PLUGIN_ID)
        http_client = httpx.AsyncClient(transport=transport, timeout=25.0)
        ctx.effect(http_client.aclose)

        async def _emit(name: str, payload: Dict[str, Any]) -> None:
            if publisher is None:
                return
            if name == f"{PLUGIN_ID}.landed":
                await publisher.publish(_core.EVENT_LANDED, _core.LandedEvent(**payload))
            elif name == f"{PLUGIN_ID}.error":
                await publisher.publish(_core.EVENT_ERROR, _core.ErrorEvent(**payload))
            elif name == f"{PLUGIN_ID}.pending":
                await publisher.publish(_core.EVENT_PENDING, _core.PendingEvent(**payload))

        engine = _core.SubEngine(
            store,
            ops,
            http_client=http_client,
            emit_event=_emit,
            log=ctx.logger,
        )

        async def scheduled_poll() -> None:
            stat = await engine.poll_all()
            ctx.logger.info(
                "115 追更轮询完成：检查 %s 部，新入库 %s 个文件，异常 %s",
                stat.get("checked", 0),
                stat.get("landed", 0),
                len(stat.get("errors") or ()),
            )

        ctx.contribute(
            SCHEDULED_TASKS,
            "poll",
            TaskDefinition(
                key=f"{ctx.entry_id}.poll",
                title="115 云盘追更轮询",
                handler=scheduled_poll,
                default_trigger_type=TriggerType.INTERVAL,
                default_interval_seconds=1800,
            ),
        )

        register_native_bridge(ctx, engine, _core.DeliverBody, version=VERSION)
        routes.mount(ctx, _core.build_router(engine))
        ctx.logger.info("%s v%s 已就绪（inline 原生全端搜索转存 + 115 追更模式）", PLUGIN_ID, VERSION)
