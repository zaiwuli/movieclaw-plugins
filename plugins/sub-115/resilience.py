"""sub-115 稳定性增强模块（借鉴 Symedia 实战模式）：

1. Telegram 单频道 429/5xx 冷却熔断 + 旧缓存优雅降级，防止持续撞墙导致 IP 被拉黑；
2. 115 分享转存与暂存目录遍历的目录级剪枝（跳过 Extras/SP/花絮/特典等无关子目录），
   节省 115 API 配额并防止蓝光花絮被误识别入库。
"""

from __future__ import annotations

import logging
import re
import time
from typing import Any

import httpx

logger = logging.getLogger("sub_115.resilience")

COOLDOWN_429_SECONDS = 900.0  # 429 限流冷却 15 分钟
COOLDOWN_5XX_SECONDS = 180.0  # 5xx 异常冷却 3 分钟

# 严格整目录名匹配英文花絮/特典目录，避免误伤 "Spy x Family" 或 "Special Ops" 等正片片名
_EN_EXCLUDED_DIR_RE = re.compile(
    r"^(?:extras?|featurettes?|bonus(?:[\s._-]*features?)?|behind[\s._-]*the[\s._-]*scenes|"
    r"deleted[\s._-]*scenes?|interviews?|trailers?|samples?|specials?|sps?|pv|cm|"
    r"ncop|nced|menus?|scans?|ost|cds?|soundtracks?|subtitles?|subs?)(?:[\s._-]*\d+)?$",
    re.IGNORECASE,
)
_ZH_EXCLUDED_DIR_KEYWORDS = ("花絮", "特典", "预告片", "幕后", "番外", "宣传片", "菜单")

_TG_CHANNEL_STATE: dict[str, dict[str, Any]] = {}


def is_excluded_dir(name: str) -> bool:
    """判断 115 目录名是否为花絮/特典/SP/预告等非正片子目录。"""
    cleaned = (name or "").strip()
    if not cleaned:
        return False
    # 剥离外层常见括号以便识别 [Extras] / (SP) / 【花絮】
    unwrapped = re.sub(r"^[\[\(（【\s]+|[\]\)）】\s]+$", "", cleaned).strip()
    if not unwrapped:
        return False
    if any(k in unwrapped for k in _ZH_EXCLUDED_DIR_KEYWORDS):
        return True
    return bool(_EN_EXCLUDED_DIR_RE.match(unwrapped))


def _norm_channel(channel: str) -> str:
    return (channel or "").strip().lstrip("@").split("/")[-1].lower()


def _filter_cached_candidates(candidates: list[Any], keyword: str) -> list[Any]:
    kw = (keyword or "").strip().lower()
    if not kw:
        return list(candidates)
    out = []
    for c in candidates:
        title = str(getattr(c, "title", "") or "").lower()
        url = str(getattr(c, "url", "") or "").lower()
        if kw in title or kw in url:
            out.append(c)
    return out


def get_tg_channel_state(channel: str) -> dict[str, Any]:
    return dict(_TG_CHANNEL_STATE.get(_norm_channel(channel), {}))


def reset_tg_channel_state() -> None:
    _TG_CHANNEL_STATE.clear()


def wrap_fetch_tg_channel(orig_fetch: Any) -> Any:
    """包装 fetch_tg_channel_with_meta：增加单频道 429/5xx 冷却熔断与旧缓存降级。"""
    if getattr(orig_fetch, "_sub115_resilience_wrapped", False):
        return orig_fetch

    async def _wrapped(
        client: httpx.AsyncClient,
        channel: str,
        *,
        keyword: str = "",
        after_msg_id: int = 0,
        retries: int = 2,
    ) -> tuple[list[Any], int, str]:
        ch = _norm_channel(channel)
        if not ch:
            return [], after_msg_id, ""

        now = time.monotonic()
        state = _TG_CHANNEL_STATE.get(ch)
        if state and now < float(state.get("cooldown_until") or 0.0):
            cached = _filter_cached_candidates(state.get("cached_candidates") or [], keyword)
            logger.info(
                "TG 频道 @%s 处于冷却期（%s，剩余 %ds），降级返回缓存 %d 条",
                ch,
                state.get("status"),
                int(state["cooldown_until"] - now),
                len(cached),
            )
            return cached, max(after_msg_id, int(state.get("cached_max_id") or 0)), str(
                state.get("cached_display_name") or ""
            )

        try:
            cands, max_id, display_name = await orig_fetch(
                client,
                channel,
                keyword=keyword,
                after_msg_id=after_msg_id,
                retries=retries,
            )
        except httpx.HTTPStatusError as exc:
            code = exc.response.status_code if exc.response is not None else 0
            if code == 429 or 500 <= code < 600:
                cd = COOLDOWN_429_SECONDS if code == 429 else COOLDOWN_5XX_SECONDS
                status = "rate_limited" if code == 429 else "failed"
                prev = _TG_CHANNEL_STATE.get(ch) or {}
                prev_cands = prev.get("cached_candidates") or []
                _TG_CHANNEL_STATE[ch] = {
                    **prev,
                    "status": status,
                    "last_error": f"HTTP {code}",
                    "cooldown_until": time.monotonic() + cd,
                }
                logger.warning("TG 频道 @%s 触发 HTTP %d，冷却 %ds", ch, code, int(cd))
                if prev_cands:
                    return (
                        _filter_cached_candidates(prev_cands, keyword),
                        max(after_msg_id, int(prev.get("cached_max_id") or 0)),
                        str(prev.get("cached_display_name") or ""),
                    )
            raise

        prev = _TG_CHANNEL_STATE.get(ch) or {}
        next_state: dict[str, Any] = {
            "status": "ok",
            "last_error": "",
            "cooldown_until": 0.0,
            "cached_candidates": prev.get("cached_candidates") or [],
            "cached_max_id": max(int(prev.get("cached_max_id") or 0), int(max_id or 0)),
            "cached_display_name": display_name or prev.get("cached_display_name") or "",
        }
        if not keyword.strip() and after_msg_id == 0:
            next_state["cached_candidates"] = list(cands)
        elif cands and not next_state["cached_candidates"]:
            next_state["cached_candidates"] = list(cands)
        _TG_CHANNEL_STATE[ch] = next_state
        return cands, max_id, display_name

    _wrapped._sub115_resilience_wrapped = True  # type: ignore[attr-defined]
    return _wrapped


def install_resilience(sources_mod: Any, sub_mod: Any, client_cls: Any) -> None:
    """幂等挂载 TG 冷却降级与 115 目录级剪枝，不修改大文件本体。"""
    # 1. TG 单频道冷却 + 降级
    wrapped_tg = wrap_fetch_tg_channel(sources_mod.fetch_tg_channel_with_meta)
    sources_mod.fetch_tg_channel_with_meta = wrapped_tg
    if hasattr(sub_mod, "fetch_tg_channel_with_meta"):
        sub_mod.fetch_tg_channel_with_meta = wrapped_tg

    # 2. 115 walk_files 目录级剪枝
    if not getattr(client_cls.walk_files, "_sub115_resilience_wrapped", False):
        from client_115 import normalize_cloud_path

        async def _pruned_walk_files(
            self: Any,
            root_path: str,
            *,
            max_depth: int = 5,
            skip_excluded_dirs: bool = True,
        ) -> list[Any]:
            files: list[Any] = []
            stack: list[tuple[str, int]] = [(normalize_cloud_path(root_path), 0)]
            while stack:
                cur_path, depth = stack.pop()
                children = await self.get_sub_files(cur_path)
                for item in children:
                    if item.is_directory:
                        if skip_excluded_dirs and is_excluded_dir(item.name):
                            logger.debug("115 遍历跳过非正片目录：%s", item.full_path)
                            continue
                        if depth < max_depth:
                            stack.append((item.full_path, depth + 1))
                    else:
                        files.append(item)
            return files

        _pruned_walk_files._sub115_resilience_wrapped = True  # type: ignore[attr-defined]
        client_cls.walk_files = _pruned_walk_files

    # 3. 115 add_shared_link 顶层分享目录剪枝（仅在同时存在正片与花絮目录时剔除花絮目录）
    if not getattr(client_cls.add_shared_link, "_sub115_resilience_wrapped", False):
        from client_115 import Cloud115Error
        from sources import parse_115_share_code

        async def _pruned_add_shared_link(
            self: Any, share_url: str, to_folder: str, password: str = ""
        ) -> int:
            code, parsed_pwd = parse_115_share_code(share_url)
            pwd = (password or parsed_pwd).strip()
            if not code:
                raise Cloud115Error("无法解析 115 分享码")
            target_cid = await self.ensure_folder(to_folder)

            snap_data = await self._request_json(
                "GET",
                "https://webapi.115.com/share/snap",
                params={"share_code": code, "receive_code": pwd, "offset": 0, "limit": 500, "cid": ""},
            )
            if not snap_data.get("state"):
                err = snap_data.get("error") or f"errno={snap_data.get('errno')}"
                raise Cloud115Error(f"读取 115 分享快照失败: {err}")
            items = [it for it in ((snap_data.get("data") or {}).get("list") or []) if isinstance(it, dict)]

            all_ids = [str(it.get("cid") or it.get("fid")) for it in items if (it.get("cid") or it.get("fid"))]
            kept_ids = [
                str(it.get("cid") or it.get("fid"))
                for it in items
                if (it.get("cid") or it.get("fid"))
                and not (not bool(it.get("fid")) and is_excluded_dir(str(it.get("n") or "")))
            ]
            # 只有同时存在保留项时才剔除，避免整包误判为空转存
            file_ids = kept_ids if kept_ids else all_ids

            recv_data = await self._request_json(
                "POST",
                "https://webapi.115.com/share/receive",
                data={
                    "share_code": code,
                    "receive_code": pwd,
                    "cid": target_cid,
                    "file_id": ",".join(file_ids) if file_ids else "0",
                },
                write=True,
            )
            if not recv_data.get("state"):
                err = recv_data.get("error") or f"errno={recv_data.get('errno')}"
                raise Cloud115Error(f"115 Cookie 转存分享失败: {err}")
            return len(file_ids)

        _pruned_add_shared_link._sub115_resilience_wrapped = True  # type: ignore[attr-defined]
        client_cls.add_shared_link = _pruned_add_shared_link
