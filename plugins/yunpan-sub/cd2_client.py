"""Zero-dependency CloudDrive2 gRPC-Web (HTTP/1.1 + proto3 wire) client.

Communicates with CloudDrive2's tonic-web endpoint on the same port (default 19798)
using ``application/grpc-web+proto`` and ``Authorization: Bearer <token>``.
All 115 write operations are paced to respect 115's ~1 QPS ceiling, and destructive
deletes are strictly guarded by a staging-root path whitelist.
"""

from __future__ import annotations

import asyncio
import posixpath
import re
import struct
from urllib.parse import unquote
from dataclasses import dataclass, field
from typing import Any

import httpx

SERVICE_PREFIX = "/clouddrive.CloudDriveFileSrv/"
_GRPC_CODES = frozenset(map(str, range(17)))
_FORMAT_ERROR = "CD2 响应格式异常，请检查服务地址与 gRPC-Web 兼容性"

# OfflineFileStatus enum values from clouddrive.proto
OFFLINE_INIT = 0
OFFLINE_DOWNLOADING = 1
OFFLINE_FINISHED = 2
OFFLINE_ERROR = 3
OFFLINE_UNKNOWN = 4

# MoveFileRequest.ConflictPolicy enum values
CONFLICT_OVERWRITE = 0
CONFLICT_RENAME = 1
CONFLICT_SKIP = 2


class CD2Error(RuntimeError):
    """Public diagnostic. Only local instructions and validated status codes belong here."""


# ---------------------------------------------------------------------------
# Minimal proto3 wire encoder / decoder (verified against clouddrive_pb2)
# ---------------------------------------------------------------------------


def _encode_varint(value: int) -> bytes:
    if value < 0:
        value &= (1 << 64) - 1
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out.append(byte | 0x80)
        else:
            out.append(byte)
            return bytes(out)


def _decode_varint(buf: bytes, pos: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while pos < len(buf):
        b = buf[pos]
        pos += 1
        result |= (b & 0x7F) << shift
        if not (b & 0x80):
            return result, pos
        shift += 7
    raise CD2Error(_FORMAT_ERROR)


def _field_varint(field_num: int, value: int, *, force: bool = False) -> bytes:
    if not value and not force:
        return b""
    return _encode_varint((field_num << 3) | 0) + _encode_varint(value)


def _field_bytes(field_num: int, data: bytes, *, force: bool = False) -> bytes:
    if not data and not force:
        return b""
    return _encode_varint((field_num << 3) | 2) + _encode_varint(len(data)) + data


def _field_str(field_num: int, text: str, *, force: bool = False) -> bytes:
    return _field_bytes(field_num, text.encode("utf-8"), force=force)


def _iter_fields(buf: bytes):
    pos = 0
    end = len(buf)
    while pos < end:
        tag, pos = _decode_varint(buf, pos)
        field_num = tag >> 3
        wire_type = tag & 0x07
        if wire_type == 0:
            val, pos = _decode_varint(buf, pos)
            yield field_num, wire_type, val
        elif wire_type == 1:
            if pos + 8 > end:
                raise CD2Error(_FORMAT_ERROR)
            val = buf[pos : pos + 8]
            pos += 8
            yield field_num, wire_type, val
        elif wire_type == 2:
            length, pos = _decode_varint(buf, pos)
            if pos + length > end:
                raise CD2Error(_FORMAT_ERROR)
            val = buf[pos : pos + length]
            pos += length
            yield field_num, wire_type, val
        elif wire_type == 5:
            if pos + 4 > end:
                raise CD2Error(_FORMAT_ERROR)
            val = buf[pos : pos + 4]
            pos += 4
            yield field_num, wire_type, val
        else:
            raise CD2Error(_FORMAT_ERROR)


def _to_signed_int64(val: int) -> int:
    return val - (1 << 64) if val >= (1 << 63) else val


# ---------------------------------------------------------------------------
# Dataclasses & codecs for the 10 CloudDrive2 RPCs
# ---------------------------------------------------------------------------


@dataclass
class CD2SystemInfo:
    is_login: bool = False
    user_name: str = ""
    system_ready: bool = False
    system_message: str = ""


@dataclass
class CD2File:
    id: str = ""
    name: str = ""
    full_path: str = ""
    size: int = 0
    is_directory: bool = False
    sha1: str = ""


@dataclass
class CD2OfflineFile:
    name: str = ""
    size: int = 0
    url: str = ""
    status: int = OFFLINE_INIT
    info_hash: str = ""
    file_id: str = ""
    percent_done: float = 0.0


@dataclass
class CD2OpResult:
    success: bool = False
    error_message: str = ""
    result_paths: list[str] = field(default_factory=list)


def encode_add_shared_link(shared_url: str, to_folder: str, password: str = "") -> bytes:
    out = _field_str(1, shared_url)
    if password:
        out += _field_str(2, password, force=True)
    out += _field_str(3, to_folder)
    return out


def encode_add_offline_files(urls: str, to_folder: str, check_after_secs: int | None = None) -> bytes:
    out = _field_str(1, urls) + _field_str(2, to_folder)
    if check_after_secs is not None:
        out += _field_varint(3, int(check_after_secs), force=True)
    return out


def encode_file_request(path: str, force_refresh: bool | None = None) -> bytes:
    out = _field_str(1, path)
    if force_refresh is not None:
        out += _field_varint(2, 1 if force_refresh else 0, force=True)
    return out


def encode_list_sub_files(path: str, force_refresh: bool = False) -> bytes:
    return _field_str(1, path) + _field_varint(2, 1 if force_refresh else 0)


def encode_find_file_by_path(parent_path: str, path: str) -> bytes:
    return _field_str(1, parent_path) + _field_str(2, path)


def encode_create_folder(parent_path: str, folder_name: str) -> bytes:
    return _field_str(1, parent_path) + _field_str(2, folder_name)


def encode_rename_files(renames: list[tuple[str, str]]) -> bytes:
    chunks = []
    for file_path, new_name in renames:
        item = _field_str(1, file_path) + _field_str(2, new_name)
        chunks.append(_field_bytes(1, item, force=True))
    return b"".join(chunks)


def encode_move_file(
    file_paths: list[str],
    dest_path: str,
    conflict_policy: int = CONFLICT_SKIP,
    move_across_clouds: bool = False,
) -> bytes:
    parts = [_field_str(1, p, force=True) for p in file_paths]
    parts.append(_field_str(2, dest_path))
    parts.append(_field_varint(3, conflict_policy, force=True))
    if move_across_clouds:
        parts.append(_field_varint(4, 1, force=True))
    return b"".join(parts)


def encode_remove_offline_files(
    info_hashes: list[str],
    path: str = "",
    delete_files: bool = False,
    cloud_name: str = "",
    cloud_account_id: str = "",
) -> bytes:
    parts = [
        _field_str(1, cloud_name),
        _field_str(2, cloud_account_id),
        _field_varint(3, 1 if delete_files else 0),
    ]
    for h in info_hashes:
        parts.append(_field_str(4, h, force=True))
    if path:
        parts.append(_field_str(5, path, force=True))
    return b"".join(parts)


def decode_system_info(buf: bytes) -> CD2SystemInfo:
    info = CD2SystemInfo()
    for num, wt, val in _iter_fields(buf):
        if num == 1 and wt == 0:
            info.is_login = bool(val)
        elif num == 2 and wt == 2:
            info.user_name = val.decode("utf-8", errors="replace")
        elif num == 3 and wt == 0:
            info.system_ready = bool(val)
        elif num == 4 and wt == 2:
            info.system_message = val.decode("utf-8", errors="replace")
    return info


def normalize_sha1(value: str) -> str:
    return value.lower() if isinstance(value, str) and re.fullmatch(r"[a-fA-F0-9]{40}", value) else ""


def decode_cloud_file(buf: bytes) -> CD2File:
    item = CD2File()
    file_type = None
    for num, wt, val in _iter_fields(buf):
        if num == 1 and wt == 2:
            item.id = val.decode("utf-8", errors="replace")
        elif num == 2 and wt == 2:
            item.name = val.decode("utf-8", errors="replace")
        elif num == 3 and wt == 2:
            item.full_path = val.decode("utf-8", errors="replace")
        elif num == 4 and wt == 0:
            item.size = _to_signed_int64(val)
        elif num == 5 and wt == 0:
            file_type = int(val)
        elif num == 30 and wt == 0:
            item.is_directory = bool(val)
        elif num in (34, 70) and wt == 2:
            # CloudDrive2 fileHashes map (field 70 on current CD2 builds, field 34 on legacy builds).
            # Prefer explicit SHA1 (key==2) over a length-based fallback.
            key, digest = None, ""
            try:
                for field_num, wire, data in _iter_fields(val):
                    if field_num == 1 and wire == 0:
                        key = data
                    elif field_num == 2 and wire == 2:
                        digest = normalize_sha1(data.decode("ascii", errors="replace"))
            except CD2Error:
                continue
            if digest and (key == 2 or not item.sha1):
                item.sha1 = digest
    if not item.is_directory and file_type == 0 and item.name:
        item.is_directory = True
    return item


def decode_sub_files_reply(buf: bytes) -> list[CD2File]:
    files: list[CD2File] = []
    for num, wt, val in _iter_fields(buf):
        if num == 1 and wt == 2:
            files.append(decode_cloud_file(val))
    return files


def decode_op_result(buf: bytes) -> CD2OpResult:
    res = CD2OpResult()
    for num, wt, val in _iter_fields(buf):
        if num == 1 and wt == 0:
            res.success = bool(val)
        elif num == 2 and wt == 2:
            res.error_message = val.decode("utf-8", errors="replace")
        elif num == 3 and wt == 2:
            res.result_paths.append(val.decode("utf-8", errors="replace"))
    return res


def decode_create_folder_result(buf: bytes) -> tuple[CD2File | None, CD2OpResult]:
    folder = None
    res = CD2OpResult()
    for num, wt, val in _iter_fields(buf):
        if num == 1 and wt == 2:
            folder = decode_cloud_file(val)
        elif num == 2 and wt == 2:
            res = decode_op_result(val)
    return folder, res


def decode_offline_file(buf: bytes) -> CD2OfflineFile:
    item = CD2OfflineFile()
    for num, wt, val in _iter_fields(buf):
        if num == 1 and wt == 2:
            item.name = val.decode("utf-8", errors="replace")
        elif num == 2 and wt == 0:
            item.size = int(val)
        elif num == 3 and wt == 2:
            item.url = val.decode("utf-8", errors="replace")
        elif num == 4 and wt == 0:
            item.status = int(val)
        elif num == 5 and wt == 2:
            item.info_hash = val.decode("utf-8", errors="replace")
        elif num == 6 and wt == 2:
            item.file_id = val.decode("utf-8", errors="replace")
        elif num == 9 and wt == 1:
            item.percent_done = struct.unpack("<d", val)[0]
    return item


def decode_offline_list_result(buf: bytes) -> list[CD2OfflineFile]:
    items: list[CD2OfflineFile] = []
    for num, wt, val in _iter_fields(buf):
        if num == 1 and wt == 2:
            items.append(decode_offline_file(val))
    return items


# ---------------------------------------------------------------------------
# gRPC-Web framing
# ---------------------------------------------------------------------------


def frame_grpc_web(payload: bytes) -> bytes:
    return b"\x00" + struct.pack(">I", len(payload)) + payload


def unframe_grpc_web(raw: bytes) -> tuple[list[bytes], dict[str, str]]:
    """Parse gRPC-Web response body into (data_messages, trailers)."""
    messages: list[bytes] = []
    trailers: dict[str, str] = {}
    pos = 0
    total = len(raw)
    while pos + 5 <= total:
        flag = raw[pos]
        length = struct.unpack(">I", raw[pos + 1 : pos + 5])[0]
        pos += 5
        if pos + length > total:
            raise CD2Error(_FORMAT_ERROR)
        body = raw[pos : pos + length]
        pos += length
        if flag & 0x80:
            for line in body.decode("utf-8", errors="replace").splitlines():
                if ":" in line:
                    k, v = line.split(":", 1)
                    trailers[k.strip().lower()] = v.strip()
        else:
            messages.append(body)
    return messages, trailers


# ---------------------------------------------------------------------------
# Path safety guard
# ---------------------------------------------------------------------------


def normalize_cd2_path(path: str) -> str:
    cleaned = "/" + "/".join(p for p in (path or "").replace("\\", "/").split("/") if p)
    return posixpath.normpath(cleaned)


def validate_safe_delete_path(target_path: str, staging_root: str) -> str:
    """Ensure ``target_path`` is strictly inside ``staging_root`` and never a root/library dir."""
    if not target_path or ".." in target_path.split("/"):
        raise CD2Error("暂存路径不安全，拒绝删除")
    root = normalize_cd2_path(staging_root)
    target = normalize_cd2_path(target_path)
    if root in ("/", "") or len([p for p in root.split("/") if p]) < 2:
        raise CD2Error("暂存根目录层级过浅，拒绝删除")
    if target == root or not target.startswith(root + "/"):
        raise CD2Error("目标路径不在暂存目录白名单内，拒绝删除")
    return target


_REPLACEABLE_EXTS = {
    ".mkv", ".mp4", ".avi", ".mov", ".ts", ".m2ts", ".flv", ".wmv", ".webm", ".rmvb",
    ".srt", ".ass", ".ssa", ".vtt", ".sub", ".sup",
}


def validate_safe_replace_file_path(file_path: str, allowed_entry_dir: str) -> str:
    """Ensure ``file_path`` is a single media/subtitle file strictly inside ``allowed_entry_dir``."""
    if not file_path or ".." in file_path.split("/"):
        raise CD2Error("洗版旧文件路径不安全，拒绝删除")
    root = normalize_cd2_path(allowed_entry_dir)
    target = normalize_cd2_path(file_path)
    if root in ("/", "") or len([p for p in root.split("/") if p]) < 3:
        raise CD2Error("条目目录层级过浅，拒绝洗版删除")
    if target == root or not target.startswith(root + "/"):
        raise CD2Error("旧文件不在条目目录内，拒绝删除")
    ext = posixpath.splitext(target)[1].lower()
    if ext not in _REPLACEABLE_EXTS:
        raise CD2Error("洗版仅允许删除视频或字幕文件")
    return target


# ---------------------------------------------------------------------------
# CloudDrive2 async client
# ---------------------------------------------------------------------------


class CD2Client:
    """Async CloudDrive2 gRPC-Web client with Bearer Token auth and QPS pacing."""

    def __init__(
        self,
        endpoint: str,
        token: str,
        *,
        pace_seconds: float = 1.5,
        timeout: float = 30.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        base = (endpoint or "").strip().rstrip("/")
        if base and not base.startswith(("http://", "https://")):
            base = "http://" + base
        self.endpoint = base
        self.token = (token or "").strip()
        self.pace_seconds = max(0.0, float(pace_seconds))
        self.timeout = timeout
        self._external_client = http_client is not None
        self._client = http_client or httpx.AsyncClient(timeout=timeout, trust_env=False)
        self._lock = asyncio.Lock()

    async def close(self) -> None:
        if not self._external_client:
            await self._client.aclose()

    async def _rpc(self, method: str, payload: bytes, *, pace: bool = False) -> list[bytes]:
        if not self.endpoint:
            raise CD2Error("未配置 CloudDrive2 地址")
        url = f"{self.endpoint}{SERVICE_PREFIX}{method}"
        headers = {
            "Content-Type": "application/grpc-web+proto",
            "Accept": "application/grpc-web+proto",
            "X-Grpc-Web": "1",
        }
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"

        async with self._lock:
            try:
                resp = await self._client.post(url, content=frame_grpc_web(payload), headers=headers)
            except httpx.TimeoutException:
                raise CD2Error("CD2 连接或读取超时，请检查服务状态") from None
            except (httpx.InvalidURL, ValueError):
                raise CD2Error("CD2 连接参数无效，请检查地址与 API Token 格式") from None
            except httpx.HTTPError as exc:
                if any(key in str(exc).lower() for key in ("tls", "ssl", "certificate")):
                    raise CD2Error("CD2 TLS 握手失败，请检查证书与系统时间") from None
                raise CD2Error("CD2 连接失败，请检查服务地址与网络") from None
            if pace and self.pace_seconds > 0:
                await asyncio.sleep(self.pace_seconds)

        if resp.status_code != 200:
            raise CD2Error(f"CD2 HTTP {resp.status_code}")

        messages, trailers = unframe_grpc_web(resp.content)
        grpc_status = trailers.get("grpc-status") or resp.headers.get("grpc-status") or "0"
        if grpc_status not in _GRPC_CODES:
            raise CD2Error("CD2 返回无效的 gRPC 状态码，请检查服务与反向代理")
        if grpc_status != "0":
            grpc_msg = unquote(trailers.get("grpc-message") or resp.headers.get("grpc-message") or "unknown error")
            hint = "，当前挂载不支持此操作" if "not supported" in grpc_msg.lower() else ""
            raise CD2Error(f"CD2 gRPC 请求失败 (status={grpc_status}){hint}")
        return messages

    async def get_system_info(self) -> CD2SystemInfo:
        msgs = await self._rpc("GetSystemInfo", b"")
        return decode_system_info(msgs[0]) if msgs else CD2SystemInfo()

    async def find_file_by_path(self, path: str) -> CD2File | None:
        norm = normalize_cd2_path(path)
        parent = posixpath.dirname(norm)
        try:
            msgs = await self._rpc("FindFileByPath", encode_find_file_by_path(parent, norm))
        except CD2Error as exc:
            if "status=5)" in str(exc):
                return None
            raise
        if not msgs:
            return None
        f = decode_cloud_file(msgs[0])
        return f if (f.id or f.name or f.full_path) else None

    async def ensure_folder(self, path: str) -> str:
        """Recursively create folder path on CD2 if missing."""
        norm = normalize_cd2_path(path)
        if norm == "/":
            return "/"
        parts = [p for p in norm.split("/") if p]
        current = ""
        for part in parts:
            parent = current or "/"
            next_path = f"{current}/{part}"
            existing = await self.find_file_by_path(next_path)
            if not existing:
                msgs = await self._rpc("CreateFolder", encode_create_folder(parent, part), pace=True)
                if msgs:
                    _, res = decode_create_folder_result(msgs[0])
                    if not res.success and "exist" not in res.error_message.lower():
                        raise CD2Error("CD2 创建目录失败，请检查挂载状态与写入权限")
            current = next_path
        return norm

    async def get_sub_files(self, path: str, *, force_refresh: bool = True) -> list[CD2File]:
        norm = normalize_cd2_path(path)
        msgs = await self._rpc("GetSubFiles", encode_list_sub_files(norm, force_refresh=force_refresh), pace=True)
        out: list[CD2File] = []
        for msg in msgs:
            out.extend(decode_sub_files_reply(msg))
        return out

    async def walk_files(self, root_path: str, *, max_depth: int = 5) -> list[CD2File]:
        """Recursively list all non-directory files under ``root_path``."""
        found: list[CD2File] = []
        queue: list[tuple[str, int]] = [(normalize_cd2_path(root_path), 0)]
        while queue:
            cur, depth = queue.pop(0)
            items = await self.get_sub_files(cur, force_refresh=True)
            for item in items:
                full = item.full_path or posixpath.join(cur, item.name)
                item.full_path = normalize_cd2_path(full)
                if (posixpath.dirname(item.full_path) != cur or
                        posixpath.basename(item.full_path) != item.name):
                    raise CD2Error("CD2 返回的目录项路径不匹配，已停止")
                if item.is_directory:
                    if depth < max_depth:
                        queue.append((item.full_path, depth + 1))
                else:
                    found.append(item)
        return found

    async def add_shared_link(self, shared_url: str, to_folder: str, password: str = "") -> None:
        norm_to = normalize_cd2_path(to_folder)
        await self._rpc("AddSharedLink", encode_add_shared_link(shared_url, norm_to, password), pace=True)

    async def add_offline_files(self, urls: str, to_folder: str) -> CD2OpResult:
        norm_to = normalize_cd2_path(to_folder)
        msgs = await self._rpc("AddOfflineFiles", encode_add_offline_files(urls, norm_to, 0), pace=True)
        res = decode_op_result(msgs[0]) if msgs else CD2OpResult(success=True)
        if not res.success:
            raise CD2Error("提交 115 离线下载失败，请检查链接和离线配额")
        return res

    async def list_offline_files(self, path: str, *, force_refresh: bool = True) -> list[CD2OfflineFile]:
        norm = normalize_cd2_path(path)
        msgs = await self._rpc(
            "ListOfflineFilesByPath",
            encode_file_request(norm, force_refresh=force_refresh),
            pace=True,
        )
        return decode_offline_list_result(msgs[0]) if msgs else []

    async def rename_files(self, renames: list[tuple[str, str]]) -> CD2OpResult:
        if not renames:
            return CD2OpResult(success=True)
        msgs = await self._rpc("RenameFiles", encode_rename_files(renames), pace=True)
        res = decode_op_result(msgs[0]) if msgs else CD2OpResult(success=True)
        if not res.success:
            raise CD2Error("CD2 改名失败，请检查权限及同名冲突")
        return res

    async def move_files(
        self,
        file_paths: list[str],
        dest_path: str,
        *,
        conflict_policy: int = CONFLICT_SKIP,
    ) -> CD2OpResult:
        if not file_paths:
            return CD2OpResult(success=True)
        norm_dest = normalize_cd2_path(dest_path)
        msgs = await self._rpc(
            "MoveFile",
            encode_move_file([normalize_cd2_path(p) for p in file_paths], norm_dest, conflict_policy=conflict_policy),
            pace=True,
        )
        res = decode_op_result(msgs[0]) if msgs else CD2OpResult(success=True)
        if not res.success:
            raise CD2Error("CD2 移动失败，请检查挂载、空间和目标目录权限")
        return res

    async def safe_delete_empty_source_dir(self, target_path: str, source_dir: str) -> bool:
        """Only remove an explicitly empty directory strictly below the pending root."""
        target = validate_safe_delete_path(target_path, source_dir)
        if target != target_path or source_dir != normalize_cd2_path(source_dir):
            raise CD2Error("整理目录路径不规范，拒绝清理")
        entry = await self.find_file_by_path(target)
        if not entry or not entry.is_directory or entry.full_path != target:
            return False
        if await self.get_sub_files(target, force_refresh=True) != []:
            return False
        result = await self.safe_delete_staging(target, source_dir, permanent=False)
        return result.success

    async def safe_delete_staging(self, target_path: str, staging_root: str, *, permanent: bool = False) -> CD2OpResult:
        """Delete a staging folder/file ONLY after passing strict staging-root whitelist checks."""
        safe_target = validate_safe_delete_path(target_path, staging_root)
        msgs = await self._rpc("DeleteFilePermanently" if permanent else "DeleteFile", encode_file_request(safe_target), pace=True)
        res = decode_op_result(msgs[0]) if msgs else CD2OpResult(success=True)
        if not res.success:
            raise CD2Error("CD2 清理暂存失败，请检查目录权限")
        return res

    async def delete_replaced_file(self, file_path: str, allowed_entry_dir: str) -> CD2OpResult:
        """Delete an old episode/movie file during best_version upgrade after new file landed."""
        safe_target = validate_safe_replace_file_path(file_path, allowed_entry_dir)
        msgs = await self._rpc("DeleteFile", encode_file_request(safe_target), pace=True)
        res = decode_op_result(msgs[0]) if msgs else CD2OpResult(success=True)
        if not res.success:
            raise CD2Error("CD2 洗版清理旧文件失败，请核对旧文件与删除权限")
        return res
