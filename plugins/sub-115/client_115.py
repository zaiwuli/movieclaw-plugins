"""Pure-Python 115 WebAPI client using Cookie authentication (zero third-party deps beyond httpx).

Replaces CloudDrive2 gRPC-Web with direct 115 WebAPI calls for:
- Cookie validity check (my.115.com nav endpoint + errno 99/990001 detection)
- Path <-> CID resolution with in-memory cache
- Directory creation & recursive file listing
- 115 share link receiving (share/snap + share/receive)
- Offline download task creation & polling (lixian.115.com)
- Batch rename, same-cloud move (with overwrite handling), and safe delete guards
"""

from __future__ import annotations

import asyncio
import posixpath
import re
import time
from dataclasses import dataclass, field
from typing import Any, Optional, Sequence
from urllib.parse import parse_qs, urlparse

import httpx

from sources import parse_115_share_code

# Conflict policies (kept aligned with SubEngine expectations)
CONFLICT_SKIP = 0
CONFLICT_OVERWRITE = 1

# Offline task statuses (115 lixian status: 0=init, 1=downloading, 2=finished, -1=failed)
OFFLINE_INIT = 0
OFFLINE_RUNNING = 1
OFFLINE_FINISHED = 2
OFFLINE_ERROR = -1

_EXPIRED_ERRNOS = {99, 990001, 990002, 40101001, 40101017}
_DEFAULT_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)


class Cloud115Error(RuntimeError):
    """Raised when a 115 WebAPI call fails or returns an error payload."""

    def __init__(self, message: str, errno: Optional[int] = None) -> None:
        super().__init__(message)
        self.errno = errno


class CookieExpiredError(Cloud115Error):
    """Raised when the configured 115 Cookie is invalid, expired, or logged out."""


@dataclass
class Account115Info:
    valid: bool = False
    user_id: str = ""
    user_name: str = ""
    error: str = ""


@dataclass
class CloudFile:
    id: str = ""
    name: str = ""
    full_path: str = ""
    size: int = 0
    is_directory: bool = False
    parent_id: str = ""


@dataclass
class OfflineTask:
    name: str = ""
    size: int = 0
    url: str = ""
    status: int = OFFLINE_INIT
    info_hash: str = ""
    file_id: str = ""
    percent_done: float = 0.0


@dataclass
class CloudOpResult:
    success: bool = False
    error_message: str = ""
    result_paths: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Path normalization & strict delete safety guards
# ---------------------------------------------------------------------------


def normalize_cloud_path(path: str) -> str:
    cleaned = "/" + "/".join(seg for seg in (path or "").replace("\\", "/").split("/") if seg)
    return cleaned if cleaned else "/"


def validate_safe_delete_path(target_path: str, staging_root: str) -> str:
    """Ensure ``target_path`` is a strict subdirectory of ``staging_root`` (depth >= 2)."""
    root = normalize_cloud_path(staging_root)
    target = normalize_cloud_path(target_path)
    root_parts = [p for p in root.split("/") if p]
    target_parts = [p for p in target.split("/") if p]
    if len(root_parts) < 1:
        raise Cloud115Error(f"拒绝删除：暂存根目录不合法 ({staging_root})")
    if target == root or not target.startswith(root + "/"):
        raise Cloud115Error(f"拒绝删除越界目录：{target} 不在暂存目录 {root} 内")
    if len(target_parts) <= len(root_parts):
        raise Cloud115Error(f"拒绝删除暂存根目录本身：{target}")
    return target


def validate_safe_replace_file_path(file_path: str, entry_root: str) -> str:
    """Ensure ``file_path`` is strictly inside ``entry_root`` (used for best_version upgrade)."""
    root = normalize_cloud_path(entry_root)
    target = normalize_cloud_path(file_path)
    root_parts = [p for p in root.split("/") if p]
    target_parts = [p for p in target.split("/") if p]
    if len(root_parts) < 2:
        raise Cloud115Error(f"拒绝洗版删除：目标片名根目录层级过浅 ({entry_root})")
    if target == root or not target.startswith(root + "/"):
        raise Cloud115Error(f"拒绝洗版删除越界文件：{target} 不在 {root} 内")
    if len(target_parts) <= len(root_parts):
        raise Cloud115Error(f"拒绝洗版删除片名目录本身：{target}")
    return target


def extract_uid_from_cookie(cookie: str) -> str:
    """Extract numeric 115 user_id from Cookie ``UID=<uid>_...``."""
    m = re.search(r"(?:^|;\s*)UID=(\d+)", cookie or "")
    return m.group(1) if m else ""


def extract_magnet_hash(url: str) -> str:
    """Extract lowercase 40-char info_hash from a magnet URI if present."""
    if not url or not url.lower().startswith("magnet:"):
        return ""
    qs = parse_qs(urlparse(url).query)
    for xt in qs.get("xt") or []:
        m = re.search(r"urn:btih:([0-9a-fA-F]{32,40})", xt)
        if m:
            return m.group(1).lower()
    return ""


# ---------------------------------------------------------------------------
# Client115
# ---------------------------------------------------------------------------


class Client115:
    """Async 115 WebAPI client using Cookie authentication."""

    def __init__(
        self,
        cookie: str,
        *,
        pace_seconds: float = 1.0,
        timeout: float = 25.0,
        http_client: Optional[httpx.AsyncClient] = None,
    ) -> None:
        self.cookie = (cookie or "").strip()
        self.pace_seconds = max(0.0, float(pace_seconds))
        self._own_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=timeout,
            follow_redirects=True,
            trust_env=False,
        )
        self._last_write_ts: float = 0.0
        self._cid_cache: dict[str, str] = {"/": "0"}
        self._uid: str = extract_uid_from_cookie(self.cookie)

    async def close(self) -> None:
        if self._own_client:
            await self._client.aclose()

    def _headers(self, *, referer: str = "https://115.com/") -> dict[str, str]:
        if not self.cookie:
            raise CookieExpiredError("未配置 115 Cookie")
        return {
            "Cookie": self.cookie,
            "Referer": referer,
            "Origin": "https://115.com",
            "User-Agent": _DEFAULT_UA,
        }

    async def _pace(self) -> None:
        if self.pace_seconds <= 0:
            return
        now = time.monotonic()
        gap = self.pace_seconds - (now - self._last_write_ts)
        if gap > 0:
            await asyncio.sleep(gap)
        self._last_write_ts = time.monotonic()

    def _check_response_auth(self, resp: httpx.Response, body: dict[str, Any]) -> None:
        if resp.status_code in (401, 403):
            raise CookieExpiredError(f"115 Cookie 已失效或无权限 (HTTP {resp.status_code})")
        errno_raw = body.get("errno")
        if errno_raw is None:
            errno_raw = body.get("errNo")
        try:
            errno = int(errno_raw) if errno_raw is not None and str(errno_raw).lstrip("-").isdigit() else None
        except Exception:
            errno = None
        if errno in _EXPIRED_ERRNOS:
            msg = str(body.get("error") or body.get("errMsg") or body.get("message") or "115 登录态已失效")
            raise CookieExpiredError(f"115 Cookie 已失效 ({msg}, errno={errno})", errno=errno)

    async def _request_json(
        self,
        method: str,
        url: str,
        *,
        params: Optional[dict[str, Any]] = None,
        data: Optional[dict[str, Any]] = None,
        write: bool = False,
        referer: str = "https://115.com/",
    ) -> dict[str, Any]:
        if write:
            await self._pace()
        try:
            resp = await self._client.request(
                method,
                url,
                params=params,
                data=data,
                headers=self._headers(referer=referer),
            )
        except httpx.HTTPError as exc:
            raise Cloud115Error(f"115 网络请求失败: {exc}") from exc

        if resp.status_code in (401, 403):
            raise CookieExpiredError(f"115 Cookie 已失效 (HTTP {resp.status_code})")
        if resp.status_code >= 500:
            raise Cloud115Error(f"115 服务端异常 (HTTP {resp.status_code})")
        try:
            body = resp.json()
        except Exception as exc:
            # 115 sometimes redirects to login HTML page when cookie is expired
            if "login" in str(resp.url).lower() or "passport" in str(resp.url).lower():
                raise CookieExpiredError("115 Cookie 已失效（已跳转登录页）") from exc
            raise Cloud115Error(f"115 返回非 JSON 数据 (HTTP {resp.status_code})") from exc
        if not isinstance(body, dict):
            raise Cloud115Error("115 返回格式异常")
        self._check_response_auth(resp, body)
        return body

    # ------------------------------------------------------------------
    # Account & Cookie check
    # ------------------------------------------------------------------

    async def check_cookie(self, *, raise_on_expired: bool = False) -> Account115Info:
        """Check whether the current 115 Cookie is valid via lightweight nav endpoint."""
        if not self.cookie:
            if raise_on_expired:
                raise CookieExpiredError("未配置 115 Cookie")
            return Account115Info(valid=False, error="未配置 115 Cookie")
        try:
            body = await self._request_json(
                "GET",
                "https://my.115.com/",
                params={"ct": "ajax", "ac": "nav"},
            )
        except CookieExpiredError as exc:
            if raise_on_expired:
                raise
            return Account115Info(valid=False, error=str(exc))
        except Cloud115Error as exc:
            if raise_on_expired:
                raise
            return Account115Info(valid=False, error=str(exc))

        if not body.get("state"):
            err = str(body.get("error") or body.get("message") or "115 Cookie 已失效或未登录")
            if raise_on_expired:
                raise CookieExpiredError(err)
            return Account115Info(valid=False, error=err)

        data = body.get("data") if isinstance(body.get("data"), dict) else {}
        uid = str(data.get("user_id") or data.get("uid") or self._uid or "").strip()
        uname = str(data.get("user_name") or data.get("uname") or "").strip()
        if not uid and not uname:
            err = "115 未返回用户信息，Cookie 可能已失效"
            if raise_on_expired:
                raise CookieExpiredError(err)
            return Account115Info(valid=False, error=err)
        if uid:
            self._uid = uid
        return Account115Info(valid=True, user_id=uid, user_name=uname or uid)

    async def _ensure_uid(self) -> str:
        if self._uid:
            return self._uid
        info = await self.check_cookie(raise_on_expired=True)
        return info.user_id

    # ------------------------------------------------------------------
    # Path <-> CID & folder operations
    # ------------------------------------------------------------------

    async def find_file_by_path(self, path: str, *, use_cache: bool = True) -> Optional[CloudFile]:
        norm = normalize_cloud_path(path)
        if norm == "/":
            return CloudFile(id="0", name="", full_path="/", is_directory=True)
        if use_cache and norm in self._cid_cache:
            cid = self._cid_cache[norm]
            return CloudFile(id=cid, name=posixpath.basename(norm), full_path=norm, is_directory=True)

        body = await self._request_json(
            "GET",
            "https://webapi.115.com/files/getid",
            params={"path": norm},
        )
        raw_id = str(body.get("id") or "").strip()
        if not body.get("state") or not raw_id or raw_id == "0":
            return None
        self._cid_cache[norm] = raw_id
        return CloudFile(id=raw_id, name=posixpath.basename(norm), full_path=norm, is_directory=True)

    async def ensure_folder(self, path: str) -> str:
        norm = normalize_cloud_path(path)
        if norm == "/":
            return "0"
        existing = await self.find_file_by_path(norm)
        if existing and existing.id:
            return existing.id

        parts = [p for p in norm.split("/") if p]
        parent_cid = "0"
        cur_path = ""
        for part in parts:
            cur_path = f"{cur_path}/{part}"
            found = await self.find_file_by_path(cur_path)
            if found and found.id:
                parent_cid = found.id
                continue
            body = await self._request_json(
                "POST",
                "https://webapi.115.com/files/add",
                data={"pid": parent_cid, "cname": part},
                write=True,
            )
            if not body.get("state"):
                # Folder may already exist due to race; re-check once before failing
                found_again = await self.find_file_by_path(cur_path, use_cache=False)
                if found_again and found_again.id:
                    parent_cid = found_again.id
                    continue
                err = body.get("error") or f"errno={body.get('errno')}"
                raise Cloud115Error(f"创建 115 目录失败 {cur_path}: {err}")
            cid = str(body.get("cid") or body.get("file_id") or "").strip()
            if not cid:
                found_again = await self.find_file_by_path(cur_path, use_cache=False)
                cid = found_again.id if found_again else ""
            if not cid:
                raise Cloud115Error(f"创建 115 目录后未获取到 CID: {cur_path}")
            self._cid_cache[cur_path] = cid
            parent_cid = cid
        return parent_cid

    async def get_sub_files(self, path: str, *, max_items: int = 5000) -> list[CloudFile]:
        norm = normalize_cloud_path(path)
        folder = await self.find_file_by_path(norm)
        if not folder:
            return []
        cid = folder.id
        items: list[CloudFile] = []
        offset = 0
        limit = 1000
        while len(items) < max_items:
            body = await self._request_json(
                "GET",
                "https://webapi.115.com/files",
                params={
                    "aid": 1,
                    "cid": cid,
                    "o": "user_ptime",
                    "asc": 0,
                    "offset": offset,
                    "show_dir": 1,
                    "limit": min(limit, max_items - len(items)),
                    "snap": 0,
                    "natsort": 1,
                    "format": "json",
                },
            )
            if not body.get("state"):
                err = body.get("error") or f"errno={body.get('errno')}"
                raise Cloud115Error(f"列举 115 目录失败 {norm}: {err}")
            rows = body.get("data") or []
            if not rows:
                break
            for row in rows:
                if not isinstance(row, dict):
                    continue
                name = str(row.get("n") or "").strip()
                if not name:
                    continue
                fid = str(row.get("fid") or "").strip()
                sub_cid = str(row.get("cid") or "").strip()
                is_dir = not bool(fid)
                item_id = sub_cid if is_dir else fid
                full_p = normalize_cloud_path(posixpath.join(norm, name))
                if is_dir and item_id:
                    self._cid_cache[full_p] = item_id
                items.append(
                    CloudFile(
                        id=item_id,
                        name=name,
                        full_path=full_p,
                        size=int(row.get("s") or 0),
                        is_directory=is_dir,
                        parent_id=cid,
                    )
                )
            total = int(body.get("count") or 0)
            offset += len(rows)
            if len(rows) < limit or (total and offset >= total):
                break
        return items

    async def walk_files(self, root_path: str, *, max_depth: int = 5) -> list[CloudFile]:
        files: list[CloudFile] = []
        stack: list[tuple[str, int]] = [(normalize_cloud_path(root_path), 0)]
        while stack:
            cur_path, depth = stack.pop()
            children = await self.get_sub_files(cur_path)
            for item in children:
                if item.is_directory:
                    if depth < max_depth:
                        stack.append((item.full_path, depth + 1))
                else:
                    files.append(item)
        return files

    # ------------------------------------------------------------------
    # Share link transfer & offline downloads
    # ------------------------------------------------------------------

    async def add_shared_link(self, share_url: str, to_folder: str, password: str = "") -> int:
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
        items = (snap_data.get("data") or {}).get("list") or []
        file_ids = [
            str(it.get("cid") or it.get("fid"))
            for it in items
            if isinstance(it, dict) and (it.get("cid") or it.get("fid"))
        ]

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

    async def add_offline_files(self, urls: str, to_folder: str) -> CloudOpResult:
        uid = await self._ensure_uid()
        target_cid = await self.ensure_folder(to_folder)
        body = await self._request_json(
            "POST",
            "https://lixian.115.com/web/lixian/",
            params={"ct": "lixian", "ac": "add_task_url"},
            data={"url": urls.strip(), "wp_path_id": target_cid, "uid": uid},
            write=True,
        )
        if not body.get("state"):
            err = body.get("error_msg") or body.get("error") or f"errno={body.get('errno')}"
            raise Cloud115Error(f"添加 115 离线下载失败: {err}")
        return CloudOpResult(success=True)

    async def list_offline_files(
        self,
        *,
        target_url: str = "",
        info_hash: str = "",
        page: int = 1,
    ) -> list[OfflineTask]:
        uid = await self._ensure_uid()
        body = await self._request_json(
            "POST",
            "https://lixian.115.com/web/lixian/",
            params={"ct": "lixian", "ac": "task_lists"},
            data={"page": page, "uid": uid},
        )
        if not body.get("state"):
            err = body.get("error_msg") or body.get("error") or f"errno={body.get('errno')}"
            raise Cloud115Error(f"查询 115 离线任务失败: {err}")

        want_hash = (info_hash or extract_magnet_hash(target_url)).lower()
        want_url = (target_url or "").strip()
        tasks: list[OfflineTask] = []
        for row in body.get("tasks") or []:
            if not isinstance(row, dict):
                continue
            r_hash = str(row.get("info_hash") or "").lower()
            r_url = str(row.get("url") or "").strip()
            if want_hash and r_hash and r_hash != want_hash:
                continue
            if not want_hash and want_url and r_url and r_url != want_url:
                continue
            raw_status = int(row.get("status") or 0)
            if raw_status == 2:
                st = OFFLINE_FINISHED
            elif raw_status < 0:
                st = OFFLINE_ERROR
            elif raw_status == 1:
                st = OFFLINE_RUNNING
            else:
                st = OFFLINE_INIT
            tasks.append(
                OfflineTask(
                    name=str(row.get("name") or ""),
                    size=int(row.get("size") or 0),
                    url=r_url,
                    status=st,
                    info_hash=r_hash,
                    file_id=str(row.get("file_id") or ""),
                    percent_done=float(row.get("percentDone") or 0.0),
                )
            )
        return tasks

    # ------------------------------------------------------------------
    # Rename, move (with overwrite protection) & safe delete
    # ------------------------------------------------------------------

    async def _resolve_item_id(self, item_or_path: str) -> str:
        val = (item_or_path or "").strip()
        if val.isdigit():
            return val
        found = await self.find_file_by_path(val, use_cache=False)
        if not found or not found.id:
            raise Cloud115Error(f"找不到 115 文件/目录: {val}")
        return found.id

    async def rename_files(self, renames: Sequence[tuple[str, str]]) -> CloudOpResult:
        if not renames:
            return CloudOpResult(success=True)
        payload: dict[str, str] = {}
        for fid_or_path, new_name in renames:
            fid = await self._resolve_item_id(fid_or_path)
            payload[f"files_new_name[{fid}]"] = new_name
        body = await self._request_json(
            "POST",
            "https://webapi.115.com/files/batch_rename",
            data=payload,
            write=True,
        )
        if not body.get("state"):
            err = body.get("error") or f"errno={body.get('errno')}"
            raise Cloud115Error(f"115 批量改名失败: {err}")
        return CloudOpResult(success=True)

    async def move_files(
        self,
        src_items: Sequence[str],
        dest_path: str,
        *,
        conflict_policy: int = CONFLICT_SKIP,
        src_names: Optional[Sequence[str]] = None,
    ) -> CloudOpResult:
        if not src_items:
            return CloudOpResult(success=True)
        dest_cid = await self.ensure_folder(dest_path)

        # 115 files/move does not silently overwrite same-named files in dest_dir.
        # For best_version upgrades, delete conflicting same-named file in dest_dir first.
        if conflict_policy == CONFLICT_OVERWRITE and src_names:
            want_names = {n for n in src_names if n}
            if want_names:
                existing = await self.get_sub_files(dest_path)
                conflict_fids = [ef.id for ef in existing if not ef.is_directory and ef.name in want_names and ef.id]
                if conflict_fids:
                    await self._delete_fids(conflict_fids, pid=dest_cid)

        payload: dict[str, str] = {"pid": dest_cid}
        for idx, item in enumerate(src_items):
            payload[f"fid[{idx}]"] = await self._resolve_item_id(item)

        body = await self._request_json(
            "POST",
            "https://webapi.115.com/files/move",
            data=payload,
            write=True,
        )
        if not body.get("state"):
            err = body.get("error") or f"errno={body.get('errno')}"
            raise Cloud115Error(f"115 移动文件失败 -> {dest_path}: {err}")
        return CloudOpResult(success=True)

    async def _delete_fids(self, fids: Sequence[str], *, pid: str = "") -> CloudOpResult:
        clean_fids = [f for f in fids if f and f != "0"]
        if not clean_fids:
            return CloudOpResult(success=True)
        payload: dict[str, str] = {f"fid[{i}]": fid for i, fid in enumerate(clean_fids)}
        if pid:
            payload["pid"] = pid
        body = await self._request_json(
            "POST",
            "https://webapi.115.com/rb/delete",
            data=payload,
            write=True,
        )
        if not body.get("state"):
            err = body.get("error") or f"errno={body.get('errno')}"
            raise Cloud115Error(f"115 删除失败: {err}")
        return CloudOpResult(success=True)

    async def safe_delete_staging(self, staging_dir: str, staging_root: str) -> CloudOpResult:
        safe_path = validate_safe_delete_path(staging_dir, staging_root)
        target = await self.find_file_by_path(safe_path, use_cache=False)
        if not target or not target.id:
            self._cid_cache.pop(safe_path, None)
            return CloudOpResult(success=True)
        root_folder = await self.find_file_by_path(staging_root)
        pid = root_folder.id if root_folder else ""
        res = await self._delete_fids([target.id], pid=pid)
        # Purge deleted staging path and any cached children
        prefix = safe_path + "/"
        for k in [k for k in self._cid_cache if k == safe_path or k.startswith(prefix)]:
            self._cid_cache.pop(k, None)
        return res

    async def delete_replaced_file(
        self,
        file_path: str,
        entry_root: str,
        *,
        file_id: str = "",
    ) -> CloudOpResult:
        safe_path = validate_safe_replace_file_path(file_path, entry_root)
        fid = (file_id or "").strip()
        if not fid:
            found = await self.find_file_by_path(safe_path, use_cache=False)
            if not found or not found.id:
                return CloudOpResult(success=True)
            fid = found.id
        return await self._delete_fids([fid])
