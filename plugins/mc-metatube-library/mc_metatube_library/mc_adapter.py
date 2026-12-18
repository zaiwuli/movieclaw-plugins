"""MovieClaw 0.53.0 宿主适配层（HOST_OPS + PLUGIN_FILES + 媒体库三态诊断）。

三态库模式自动识别（经 MovieClaw 0.53.0 `services/library/cloud.py:50-57` 核实）：
1. `local`：本地硬盘 / 挂载目录 `video` 库（root_paths 非空且无云盘文件夹 / .movieclaw-cloud 路径）
2. `cloud_hidden_sidecar`：`cloud-115` 等网盘 `video` 库且已挂载空本地目录 `root_paths[0]`
   —— MovieClaw 为网盘文件生成 `<root_paths[0]>/.movieclaw-cloud/<account_id>/...` 虚拟路径，
   插件经 PLUGIN_FILES 在本地隐藏目录写旁车并调 `library.items.refresh-metadata`，实现 0 写入 115 的原生海报墙。
3. `cloud_no_root`：`cloud-115` 纯网盘库但未挂空本地目录（`root_paths` 为空，虚拟路径落到 `/.movieclaw-cloud/...`）
   —— 优雅降级为仅写入插件私密海报墙与私有缓存，不触发越权写盘，并在 UI 给出挂 1 个空本地目录并重扫的引导卡片。
"""

from __future__ import annotations

import asyncio
import posixpath
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Dict, List, Optional, Sequence


CLOUD_HIDDEN_DIR = ".movieclaw-cloud"


@dataclass
class LibraryDiagnosis:
    mc_library_id: int
    name: str
    kind: str
    source_mode: str  # local | cloud_hidden_sidecar | cloud_no_root
    can_write_sidecar: bool
    generate_thumbnails: bool
    health_status: str  # ready_native | warn_thumbnails_off | degraded_cloud_no_root
    root_paths: List[str] = field(default_factory=list)
    cloud_folders_count: int = 0
    warnings: List[str] = field(default_factory=list)
    guidance: str = ""

    def to_dict(self) -> Dict[str, Any]:
        return {
            "mc_library_id": self.mc_library_id,
            "name": self.name,
            "kind": self.kind,
            "source_mode": self.source_mode,
            "can_write_sidecar": self.can_write_sidecar,
            "generate_thumbnails": self.generate_thumbnails,
            "health_status": self.health_status,
            "root_paths": list(self.root_paths),
            "cloud_folders_count": self.cloud_folders_count,
            "warnings": list(self.warnings),
            "guidance": self.guidance,
        }


def is_cloud_virtual_path(file_path: str) -> bool:
    norm = (file_path or "").replace("\\", "/")
    return f"/{CLOUD_HIDDEN_DIR}/" in norm or norm.startswith(f"{CLOUD_HIDDEN_DIR}/")


def is_unwritable_root_cloud_path(file_path: str) -> bool:
    norm = (file_path or "").replace("\\", "/")
    return norm.startswith(f"/{CLOUD_HIDDEN_DIR}/")


def diagnose_library(
    lib: Dict[str, Any],
    *,
    sample_file_paths: Sequence[str] = (),
) -> LibraryDiagnosis:
    lid = int(lib.get("id") or 0)
    name = str(lib.get("name") or f"Library #{lid}")
    kind = str(lib.get("kind") or "video")
    root_paths = [str(p).strip() for p in (lib.get("root_paths") or []) if str(p).strip()]
    cloud_folders = lib.get("cloud_folders") or []
    cloud_count = len(cloud_folders) if isinstance(cloud_folders, list) else 0
    gen_thumbs = bool(lib.get("generate_thumbnails", True))

    has_cloud_path = any(is_cloud_virtual_path(p) for p in sample_file_paths)
    has_unwritable_cloud_path = any(is_unwritable_root_cloud_path(p) for p in sample_file_paths)
    is_cloud = cloud_count > 0 or has_cloud_path

    if is_cloud:
        if root_paths and not has_unwritable_cloud_path:
            source_mode = "cloud_hidden_sidecar"
            can_write = True
        else:
            source_mode = "cloud_no_root"
            can_write = False
    else:
        if root_paths:
            source_mode = "local"
            can_write = True
        else:
            source_mode = "cloud_no_root"
            can_write = False

    warnings: List[str] = []
    guidance = ""
    if source_mode == "cloud_no_root":
        health_status = "degraded_cloud_no_root"
        warnings.append("当前网盘库未挂载空本地目录，虚拟路径位于 /.movieclaw-cloud/（无写入权限），已自动降级为仅写入插件私密海报墙。")
        guidance = (
            "如需点亮 MovieClaw 原生海报墙（Web / iOS / TV 全端显示且 0 写入 115）："
            "请在 MovieClaw 媒体库设置中为该库挂载 1 个空本地目录（如 /data/sidecar-cache/lib1），"
            "保持「生成缩略图」开启，然后重新扫描一次媒体库即可。"
        )
    elif not gen_thumbs:
        health_status = "warn_thumbnails_off"
        warnings.append(
            "MovieClaw 该媒体库未开启「生成缩略图 (generate_thumbnails=false)」，"
            "MovieClaw 会连本地 -poster.jpg 一并跳过，导致原生海报墙不显示海报。"
        )
        guidance = (
            "请在 MovieClaw 媒体库设置中开启「生成缩略图」："
            "存在 -poster.jpg 时 MovieClaw 会直接读取海报不抓帧；未刮到的网盘条目因本地无视频本体不会消耗 115 流量。"
        )
    else:
        health_status = "ready_native"
        if source_mode == "cloud_hidden_sidecar":
            guidance = (
                f"已就绪：115 侧 100% 只读，旁车将写入 {root_paths[0]}/.movieclaw-cloud/... "
                "并自动触发 MovieClaw 原生元数据与海报同步。"
            )
        else:
            guidance = "本地媒体库已就绪：支持复用既有 NFO、按开关写旁车并自动刷新 MovieClaw 原生海报墙。"

    return LibraryDiagnosis(
        mc_library_id=lid,
        name=name,
        kind=kind,
        source_mode=source_mode,
        can_write_sidecar=can_write,
        generate_thumbnails=gen_thumbs,
        health_status=health_status,
        root_paths=root_paths,
        cloud_folders_count=cloud_count,
        warnings=warnings,
        guidance=guidance,
    )


def sidecar_paths_for(file_path: str) -> Dict[str, str]:
    """根据 MovieClaw 台账中的 file_path 计算同名旁车路径（不修改视频本体）。"""
    norm = (file_path or "").replace("\\", "/")
    parent = posixpath.dirname(norm)
    base = posixpath.basename(norm)
    stem, _ = posixpath.splitext(base)
    return {
        "parent": parent,
        "stem": stem,
        "nfo": posixpath.join(parent, f"{stem}.nfo"),
        "poster": posixpath.join(parent, f"{stem}-poster.jpg"),
        "fanart": posixpath.join(parent, f"{stem}-fanart.jpg"),
        "alt_poster_jpg": posixpath.join(parent, f"{stem}.jpg"),
        "dir_poster": posixpath.join(parent, "poster.jpg"),
        "dir_fanart": posixpath.join(parent, "fanart.jpg"),
    }


class MovieClawAdapter:
    """封装 MovieClaw 宿主 HOST_OPS 与 PLUGIN_FILES 访问。"""

    def __init__(self, ops: Any, files: Any) -> None:
        self.ops = ops
        self.files = files

    # ---- HOST_OPS ----
    async def list_video_libraries(self) -> List[Dict[str, Any]]:
        try:
            res = await self.ops.call("library.list", {"kind": "video"})
        except Exception:
            res = await self.ops.call("library.list", {})
        libs = res if isinstance(res, list) else (res.get("items", []) if isinstance(res, dict) else [])
        return [lib for lib in libs if isinstance(lib, dict) and str(lib.get("kind") or "") == "video"]

    async def get_library(self, library_id: int) -> Dict[str, Any]:
        res = await self.ops.call("library.get", {"library_id": int(library_id)})
        return dict(res) if isinstance(res, dict) else {}

    async def list_library_items(
        self,
        library_id: int,
        *,
        page_size: int = 200,
        on_page: Optional[Callable[[int], Awaitable[None]]] = None,
    ) -> List[Dict[str, Any]]:
        all_items: List[Dict[str, Any]] = []
        offset = 0
        while True:
            page = await self.ops.call(
                "library.items.list",
                {
                    "library_id": int(library_id),
                    "limit": page_size,
                    "offset": offset,
                },
            )
            if isinstance(page, dict) and isinstance(page.get("items"), list):
                batch = page["items"]
            elif isinstance(page, list):
                batch = page
            else:
                batch = []
            for row in batch:
                if isinstance(row, dict):
                    all_items.append(row)
            if on_page is not None:
                try:
                    await on_page(len(all_items))
                except Exception:
                    pass
            if len(batch) < page_size:
                break
            offset += page_size
            if offset > 50000:
                break
        return all_items

    async def get_library_item(self, library_id: int, media_item_id: int) -> Dict[str, Any]:
        res = await self.ops.call(
            "library.items.get",
            {
                "library_id": int(library_id),
                "media_item_id": int(media_item_id),
            },
        )
        return dict(res) if isinstance(res, dict) else {}

    async def refresh_item_metadata(self, library_id: int, media_item_id: int) -> Dict[str, Any]:
        res = await self.ops.call(
            "library.items.refresh-metadata",
            {
                "library_id": int(library_id),
                "media_item_id": int(media_item_id),
            },
        )
        return dict(res) if isinstance(res, dict) else {"started": True}

    async def refresh_library_metadata(self, library_id: int) -> Dict[str, Any]:
        res = await self.ops.call(
            "library.metadata.refresh-library",
            {"library_id": int(library_id)},
        )
        return dict(res) if isinstance(res, dict) else {"started": True}

    async def scan_library(self, library_id: int, *, paths: Optional[List[str]] = None) -> Dict[str, Any]:
        body: Dict[str, Any] = {}
        if paths:
            body["paths"] = paths
        res = await self.ops.call(
            "library.scan.start",
            {"library_id": int(library_id), "body": body},
        )
        return dict(res) if isinstance(res, dict) else {"started": True}

    # ---- PLUGIN_FILES ----
    def private_images_dir(self) -> str:
        return str(self.files.path("plugin", "images"))

    async def file_exists(self, path: str) -> bool:
        try:
            return bool(await self.files.exists(path))
        except (PermissionError, OSError, ValueError):
            return False

    async def read_bytes(self, path: str) -> Optional[bytes]:
        try:
            fh = await self.files.open(path, "rb")
        except (PermissionError, FileNotFoundError, OSError, ValueError):
            return None
        try:
            return await asyncio.to_thread(fh.read)
        except OSError:
            return None
        finally:
            try:
                await asyncio.to_thread(fh.close)
            except OSError:
                pass

    async def read_text(self, path: str) -> Optional[str]:
        raw = await self.read_bytes(path)
        if raw is None:
            return None
        return raw.decode("utf-8", errors="replace")

    async def write_bytes(self, path: str, data: bytes) -> bool:
        """经 PLUGIN_FILES 创建父目录（含 .movieclaw-cloud 子目录）并写出字节。"""
        if is_unwritable_root_cloud_path(path):
            return False
        parent = posixpath.dirname(path.replace("\\", "/"))
        try:
            if parent:
                await self.files.makedirs(parent)
            fh = await self.files.open(path, "wb")
        except (PermissionError, OSError, ValueError):
            return False
        try:
            await asyncio.to_thread(fh.write, data)
            return True
        except OSError:
            return False
        finally:
            try:
                await asyncio.to_thread(fh.close)
            except OSError:
                pass

    async def write_text(self, path: str, text: str) -> bool:
        return await self.write_bytes(path, text.encode("utf-8"))
