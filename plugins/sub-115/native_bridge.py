"""MovieClaw 原生入口桥接：虚拟站点（sub-115）+ 115 转存下载器适配器 + 自动分流钩子。

让 Web / iOS / Android / HarmonyOS / TV 的原生「推荐页 → 资源搜索 → 点击下载」
直接复用 sub-115 的 PanSou + Telegram 群搜索与 115 云端转存/整理/定向扫库链路，
零改动 MovieClaw 源码。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import logging
from pathlib import Path
from typing import Any, Callable
from urllib.parse import parse_qs, urlencode, urlparse

from pydantic import BaseModel, Field

SITE_ID = "sub_115"
DOWNLOADER_TYPE = "sub_115"
_DL_URL_PREFIX = "https://sub-115.local/dl"

_ACTIVE_ENGINE: Any = None
_ACTIVE_LOGGER: logging.Logger = logging.getLogger("sub_115.native_bridge")
_ACTIVE_VERSION: str = "0.2.2"
_CACHED_DOWNLOADER_ID: int | None = None
_BG_TASKS: set[asyncio.Task[Any]] = set()
_INFLIGHT_HASHES: set[str] = set()


# ---------------------------------------------------------------------------
# 轻量 bencode 编解码（仅用于把 115/磁力载荷封进合法的最小虚拟 .torrent 字节）
# ---------------------------------------------------------------------------


def bencode(value: Any) -> bytes:
    if isinstance(value, bool):
        return f"i{int(value)}e".encode("ascii")
    if isinstance(value, int):
        return f"i{value}e".encode("ascii")
    if isinstance(value, bytes):
        return f"{len(value)}:".encode("ascii") + value
    if isinstance(value, str):
        raw = value.encode("utf-8")
        return f"{len(raw)}:".encode("ascii") + raw
    if isinstance(value, (list, tuple)):
        return b"l" + b"".join(bencode(v) for v in value) + b"e"
    if isinstance(value, dict):
        items = sorted(
            ((k.encode("utf-8") if isinstance(k, str) else bytes(k)), v)
            for k, v in value.items()
        )
        return b"d" + b"".join(bencode(k) + bencode(v) for k, v in items) + b"e"
    raise TypeError(f"Unsupported bencode type: {type(value)!r}")


def bdecode(data: bytes) -> Any:
    def _parse(pos: int) -> tuple[Any, int]:
        token = data[pos : pos + 1]
        if token == b"i":
            end = data.index(b"e", pos + 1)
            return int(data[pos + 1 : end]), end + 1
        if token == b"l":
            pos += 1
            out = []
            while data[pos : pos + 1] != b"e":
                val, pos = _parse(pos)
                out.append(val)
            return out, pos + 1
        if token == b"d":
            pos += 1
            out = {}
            while data[pos : pos + 1] != b"e":
                key, pos = _parse(pos)
                val, pos = _parse(pos)
                out[key] = val
            return out, pos + 1
        if token.isdigit():
            colon = data.index(b":", pos)
            length = int(data[pos:colon])
            start = colon + 1
            return data[start : start + length], start + length
        raise ValueError(f"Invalid bencode token at {pos}: {token!r}")

    val, _ = _parse(0)
    return val


def encode_download_url(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    token = base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")
    return f"{_DL_URL_PREFIX}?{urlencode({'p': token})}"


def decode_download_url(url: str) -> dict[str, Any]:
    parsed = urlparse(url or "")
    params = parse_qs(parsed.query)
    token = (params.get("p") or [""])[0]
    if not token:
        return {"url": url, "password": "", "title": "", "link_type": ""}
    pad = "=" * (-len(token) % 4)
    raw = base64.urlsafe_b64decode(token + pad)
    data = json.loads(raw.decode("utf-8"))
    return data if isinstance(data, dict) else {}


def build_virtual_torrent(payload: dict[str, Any]) -> bytes:
    """构造可通过 MovieClaw compute_info_hash() 校验的最小合法 .torrent 字节。"""
    title = (payload.get("title") or payload.get("url") or "sub-115").strip()[:180]
    url_key = (payload.get("url") or title).strip()
    digest = hashlib.sha1(url_key.encode("utf-8")).digest()
    comment = json.dumps(
        {
            "sub115": 1,
            "url": payload.get("url") or "",
            "password": payload.get("password") or "",
            "title": title,
            "link_type": payload.get("link_type") or "",
        },
        ensure_ascii=False,
        separators=(",", ":"),
    ).encode("utf-8")
    torrent = {
        b"comment": comment,
        b"created by": b"sub-115",
        b"info": {
            b"length": 1,
            b"name": title.encode("utf-8"),
            b"piece length": 16384,
            b"pieces": digest,
        },
    }
    return bencode(torrent)


def parse_virtual_torrent(data: bytes) -> dict[str, Any] | None:
    try:
        decoded = bdecode(data)
    except Exception:
        return None
    if not isinstance(decoded, dict):
        return None
    raw_comment = decoded.get(b"comment")
    if not isinstance(raw_comment, bytes):
        return None
    try:
        payload = json.loads(raw_comment.decode("utf-8"))
    except Exception:
        return None
    if isinstance(payload, dict) and payload.get("sub115") == 1:
        return payload
    return None


def compute_virtual_info_hash(data: bytes) -> str:
    try:
        decoded = bdecode(data)
        if isinstance(decoded, dict) and isinstance(decoded.get(b"info"), dict):
            return hashlib.sha1(bencode(decoded[b"info"])).hexdigest()
    except Exception:
        pass
    return hashlib.sha1(data).hexdigest()


# ---------------------------------------------------------------------------
# 运行时绑定 & 异步后台投递
# ---------------------------------------------------------------------------


def bind_engine(engine: Any, *, version: str = "0.2.2", logger: logging.Logger | None = None) -> None:
    global _ACTIVE_ENGINE, _ACTIVE_VERSION, _ACTIVE_LOGGER
    _ACTIVE_ENGINE = engine
    _ACTIVE_VERSION = version
    if logger is not None:
        _ACTIVE_LOGGER = logger


def set_cached_downloader_id(downloader_id: int | None) -> None:
    global _CACHED_DOWNLOADER_ID
    _CACHED_DOWNLOADER_ID = downloader_id


async def refresh_cached_downloader_id() -> int | None:
    """在后台或懒加载时从宿主 DB 查出已启用的 sub_115 下载器 ID 并缓存。"""
    global _CACHED_DOWNLOADER_ID
    try:
        from sqlmodel import select
        from movieclaw_db.engine import get_database
        from movieclaw_db.models import DownloaderClient
        from movieclaw_db.models.site_credential import ConfigStatus

        async with get_database().session() as session:
            result = await session.execute(
                select(DownloaderClient.id).where(
                    DownloaderClient.type == DOWNLOADER_TYPE,
                    DownloaderClient.enabled.is_(True),  # type: ignore[attr-defined]
                    DownloaderClient.status == ConfigStatus.ACTIVE,
                )
            )
            row_id = result.scalars().first()
            _CACHED_DOWNLOADER_ID = int(row_id) if row_id is not None else None
    except Exception as exc:
        _ACTIVE_LOGGER.debug("查询 sub_115 下载器 ID 跳过：%s", exc)
    return _CACHED_DOWNLOADER_ID


def _format_deliver_text(url: str, password: str, title: str) -> str:
    parts = [url.strip()]
    if password.strip():
        parts.append(f"提取码: {password.strip()}")
    if title.strip() and title.strip() not in url:
        parts.append(title.strip())
    return "\n".join(parts)


async def _run_deliver_background(
    engine: Any,
    deliver_body_cls: Callable[..., Any],
    *,
    url: str,
    password: str,
    title: str,
) -> None:
    text = _format_deliver_text(url, password, title)
    try:
        res = await engine.deliver_text(
            deliver_body_cls(text=text, title=title or None, mode="oneshot")
        )
        _ACTIVE_LOGGER.info(
            "sub-115 原生转存完成：title=%s status=%s",
            title or url,
            (res or {}).get("status"),
        )
    except Exception as exc:
        _ACTIVE_LOGGER.warning("sub-115 原生转存失败（%s）：%s", title or url, exc)
        try:
            await engine._notify(
                "sub-115.error",
                {"title": title or "115 转存", "reason": str(exc)},
            )
        except Exception:
            pass


def _spawn_deliver(
    engine: Any,
    deliver_body_cls: Callable[..., Any],
    *,
    url: str,
    password: str,
    title: str,
    dedupe_key: str = "",
) -> bool:
    if dedupe_key and dedupe_key in _INFLIGHT_HASHES:
        return False
    if dedupe_key:
        _INFLIGHT_HASHES.add(dedupe_key)
    task = asyncio.create_task(
        _run_deliver_background(engine, deliver_body_cls, url=url, password=password, title=title)
    )
    _BG_TASKS.add(task)

    def _done(t: asyncio.Task[Any]) -> None:
        _BG_TASKS.discard(t)
        if dedupe_key:
            _INFLIGHT_HASHES.discard(dedupe_key)

    task.add_done_callback(_done)
    return True


# ---------------------------------------------------------------------------
# MovieClaw 原生站点 & 下载器适配器工厂（宿主环境下才加载）
# ---------------------------------------------------------------------------


def _item_to_subtitle(it: dict[str, Any]) -> str:
    src = it.get("source") or ""
    ch = (it.get("channel") or "").lstrip("@")
    source_label = "PanSou" if src == "pansou" else (f"TG @{ch}" if ch else "TG")
    lt = (it.get("link_type") or "115").lower()
    lt_label = "115分享" if lt == "115" else ("磁力" if lt == "magnet" else lt.upper())
    parts = [f"{source_label} · {lt_label}"]
    specs = it.get("specs") or []
    if specs:
        parts.append(" ".join(str(s) for s in specs[:4]))
    pwd = (it.get("password") or "").strip()
    if pwd:
        parts.append(f"提取码:{pwd}")
    return " | ".join(parts)


def _build_torrent_list_item(it: dict[str, Any], item_cls: Any) -> Any:
    url = (it.get("url") or "").strip()
    title = (it.get("title") or url).strip()
    tid = hashlib.sha1(url.encode("utf-8")).hexdigest()[:12]
    dl_url = encode_download_url(
        {
            "url": url,
            "password": (it.get("password") or "").strip(),
            "title": title,
            "link_type": (it.get("link_type") or "115").strip(),
        }
    )
    return item_cls(
        torrent_id=tid,
        title=title,
        subtitle=_item_to_subtitle(it),
        seeders=1,
        free=True,
        download_volume_factor=0.0,
        detail_url=url or None,
        download_url=dl_url,
    )


def register_native_bridge(ctx: Any, engine: Any, deliver_body_cls: Callable[..., Any], *, version: str) -> None:
    """在 inline 插件 apply(ctx) 中注册虚拟站点、115 下载器适配器与自动分流钩子。"""
    bind_engine(engine, version=version, logger=ctx.logger)

    from movieclaw_api import hooks
    from movieclaw_api.plugins.keys import SITE_CLASSES, SITE_DATA_PACKS
    from movieclaw_sdk.downloaders import (
        DOWNLOADER_ADAPTERS,
        BaseDownloader,
        DownloaderAdapter,
        DownloaderConnectError,
        DownloaderInfo,
        DownloaderLimits,
        DownloaderSubmitError,
        DownloadRequest,
        SubmitResult,
        TorrentBrief,
        TorrentStatus,
    )
    from movieclaw_tracker.base import BaseSite
    from movieclaw_tracker.models import (
        AuthResult,
        AuthState,
        SearchQuery,
        SearchResult,
        TorrentDetail,
        TorrentListItem,
        TorrentListPage,
        UserProfile,
    )

    class Sub115Site(BaseSite):
        """原生搜索源：复用 sub-115 的 PanSou + Telegram 群聚合搜索。"""

        def __init__(
            self,
            *,
            site_id: str,
            base_url: str,
            client: Any,
            auth_manager: Any,
            web_base_url: str | None = None,
            timezone: str = "Asia/Shanghai",
            **_extra: Any,
        ) -> None:
            super().__init__(
                site_id=site_id,
                base_url=base_url,
                client=client,
                auth_manager=auth_manager,
                web_base_url=web_base_url,
                timezone=timezone,
            )

        async def authenticate(self) -> AuthResult:
            return AuthResult(success=True, state=AuthState.AUTHENTICATED, message="sub-115 搜索源已就绪")

        async def check_auth(self) -> bool:
            return True

        async def list_torrents(self, page: int = 1, categories: Any = None) -> TorrentListPage:
            if page > 1 or _ACTIVE_ENGINE is None:
                return TorrentListPage(items=[], page=page, has_more=False)
            res = await _ACTIVE_ENGINE.list_tg_cache(limit=40)
            items = [_build_torrent_list_item(it, TorrentListItem) for it in (res.get("items") or [])]
            return TorrentListPage(items=items, page=page, total_pages=1, has_more=False)

        async def search(self, query: SearchQuery) -> SearchResult:
            if query.page > 1 or _ACTIVE_ENGINE is None or not (query.keyword or "").strip():
                return SearchResult(items=[], page=query.page, has_more=False)
            res = await _ACTIVE_ENGINE.search_resources(query.keyword, live=False, limit=40)
            items = [_build_torrent_list_item(it, TorrentListItem) for it in (res.get("items") or [])]
            return SearchResult(
                items=items,
                page=query.page,
                total_pages=1,
                total_results=len(items),
                has_more=False,
            )

        async def get_torrent_detail(self, url: str) -> TorrentDetail:
            payload = decode_download_url(url)
            title = payload.get("title") or url
            return TorrentDetail(
                torrent_id=hashlib.sha1(url.encode("utf-8")).hexdigest()[:12],
                title=title,
                free=True,
                download_volume_factor=0.0,
            )

        async def download_torrent(self, url: str) -> bytes:
            payload = decode_download_url(url)
            return build_virtual_torrent(payload)

        async def get_user_profile(self) -> UserProfile:
            return UserProfile(user_id="sub-115", username="sub-115", user_class="115 Cloud")

    class Sub115Connection(BaseModel):
        url: str = Field(
            default="sub-115://local",
            title="标识地址（保持默认即可，认证复用 sub-115 插件里的 115 Cookie）",
            examples=["sub-115://local"],
        )

    class Sub115Downloader(BaseDownloader):
        """原生下载器适配器：收到点击后后台调 sub-115 转存到 115、整理并触发定向扫库。"""

        async def test_connection(self) -> DownloaderInfo:
            if _ACTIVE_ENGINE is None:
                raise DownloaderConnectError("sub-115 插件尚未就绪")
            settings = await _ACTIVE_ENGINE.get_settings()
            if not (settings.cookie_115 or "").strip():
                raise DownloaderConnectError("请先在 sub-115 插件页面扫码登录或填写 115 Cookie")
            await refresh_cached_downloader_id()
            return DownloaderInfo(type=DOWNLOADER_TYPE, version=_ACTIVE_VERSION)

        async def submit(self, request: DownloadRequest) -> SubmitResult:
            if _ACTIVE_ENGINE is None:
                raise DownloaderSubmitError("sub-115 插件尚未就绪")
            settings = await _ACTIVE_ENGINE.get_settings()
            if not (settings.cookie_115 or "").strip():
                raise DownloaderSubmitError("未配置 115 Cookie，请先在 sub-115 插件页登录 115")

            url = ""
            password = ""
            title = ""
            info_hash: str | None = None

            if request.torrent_bytes is not None:
                payload = parse_virtual_torrent(request.torrent_bytes)
                if not payload or not (payload.get("url") or "").strip():
                    raise DownloaderSubmitError("仅支持 sub-115 虚拟站点资源或磁力链接")
                url = str(payload.get("url") or "").strip()
                password = str(payload.get("password") or "").strip()
                title = str(payload.get("title") or "").strip()
                info_hash = compute_virtual_info_hash(request.torrent_bytes)
            elif request.magnet:
                url = request.magnet.strip()
                info_hash = self._resolve_info_hash(request) or hashlib.sha1(url.encode("utf-8")).hexdigest()
            else:
                raise DownloaderSubmitError("缺少有效的资源链接")

            started = _spawn_deliver(
                _ACTIVE_ENGINE,
                deliver_body_cls,
                url=url,
                password=password,
                title=title,
                dedupe_key=info_hash or url,
            )
            return SubmitResult(info_hash=info_hash, name=title or url[:60], already_exists=not started)

        async def get_torrent(self, info_hash: str, *, include_files: bool = False) -> TorrentStatus | None:
            return None

        async def list_torrents(self) -> list[TorrentBrief]:
            # cloud-115 直连模式不走本地监听导入，返回空列表避免宿主扫描不存在的本地路径
            return []

        async def delete_torrent(self, info_hash: str, *, delete_files: bool = False) -> None:
            return None

        async def set_location(self, info_hash: str, save_path: str) -> None:
            return None

        async def set_file_selection(self, info_hash: str, selected_indices: list[int]) -> None:
            return None

        async def resume(self, info_hash: str) -> None:
            return None

        async def get_limits(self) -> DownloaderLimits:
            return DownloaderLimits()

        async def set_limits(self, limits: DownloaderLimits) -> None:
            return None

        async def transfer_speeds(self) -> tuple[int, int]:
            return (0, 0)

        async def set_download_limits(self, info_hashes: list[str], limit_bytes: int | None) -> None:
            return None

        async def set_upload_limits(self, info_hashes: list[str], limit_bytes: int | None) -> None:
            return None

        async def close(self) -> None:
            return None

    async def pick_sub115_downloader(query: hooks.DownloaderQuery) -> hooks.DownloaderChoice | None:
        if query.site_id != SITE_ID:
            return None
        dl_id = _CACHED_DOWNLOADER_ID
        if dl_id is None:
            dl_id = await refresh_cached_downloader_id()
        if dl_id is None:
            return None
        return hooks.DownloaderChoice(downloader_id=dl_id, reason="sub-115 资源自动走 115 转存")

    sites_dir = Path(__file__).resolve().parent / "sites"
    ctx.contribute(SITE_CLASSES, SITE_ID, Sub115Site)
    if sites_dir.is_dir():
        ctx.contribute(SITE_DATA_PACKS, SITE_ID, sites_dir)
    ctx.contribute(
        DOWNLOADER_ADAPTERS,
        DOWNLOADER_TYPE,
        DownloaderAdapter(
            type=DOWNLOADER_TYPE,
            title="sub-115 (115 转存)",
            factory=Sub115Downloader,
            connection=Sub115Connection,
        ),
    )
    ctx.on(hooks.DOWNLOADER_SELECT, pick_sub115_downloader)
    ctx.logger.info("sub-115 原生全端桥接已注册（虚拟站点 sub-115 + 115 转存适配器 + 自动分流）")
