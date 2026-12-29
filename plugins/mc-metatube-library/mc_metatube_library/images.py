"""图片下载（域名白名单防 SSRF）、Pillow 2:3 竖版海报裁切与插件私有磁盘缓存。"""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import posixpath
from io import BytesIO
from typing import Any, Iterable, List, Optional
from urllib.parse import urlparse

import httpx
from PIL import Image, ImageOps, UnidentifiedImageError

MAX_IMAGE_BYTES = 12 * 1024 * 1024
MAX_FANART_WIDTH = 1920
MAX_POSTER_HEIGHT = 1200

DEFAULT_IMAGE_WHITELIST: List[str] = [
    "cdn.jsdelivr.net",
    "raw.githubusercontent.com",
    "pics.dmm.co.jp",
    "pics.dmm.com",
    "awsimgsrc.dmm.co.jp",
    "image.mgstage.com",
    "www.prestige-av.com",
    "c0.jdbstatic.com",
    "jdbstatic.com",
    "www.javbus.com",
    "javbus.com",
    "www.caribbeancom.com",
    "www.1pondo.tv",
    "www.heyzo.com",
    "smovie.1pondo.tv",
]


def _is_private_host(hostname: str) -> bool:
    host = (hostname or "").strip().lower()
    if not host:
        return True
    if host in ("localhost", "ip6-localhost"):
        return True
    try:
        ip = ipaddress.ip_address(host)
        return ip.is_private or ip.is_loopback or ip.is_link_local or ip.is_reserved
    except ValueError:
        return False


def is_url_allowed(
    url: str,
    *,
    whitelist: Iterable[str] = DEFAULT_IMAGE_WHITELIST,
    metatube_base_url: str = "",
    allowed_base_urls: Iterable[str] = (),
) -> bool:
    """校验图片 URL 是否在白名单或与已配置的 MetaTube/Aeterna 同源，防 SSRF。"""
    parsed = urlparse((url or "").strip())
    if parsed.scheme not in ("http", "https"):
        return False
    host = (parsed.hostname or "").strip().lower()
    if not host:
        return False

    # 允许用户显式配置的 MetaTube/Aeterna 同源地址（含内网/本地测试服务）
    for base_url in (metatube_base_url, *allowed_base_urls):
        if not base_url:
            continue
        mt_parsed = urlparse(str(base_url).strip())
        mt_host = (mt_parsed.hostname or "").strip().lower()
        if mt_host and host == mt_host and (parsed.port or (443 if parsed.scheme == "https" else 80)) == (
            mt_parsed.port or (443 if mt_parsed.scheme == "https" else 80)
        ):
            return True

    if _is_private_host(host):
        return False

    for domain in whitelist:
        d = (domain or "").strip().lower().lstrip(".")
        if not d:
            continue
        if d == "*":
            return True
        if host == d or host.endswith("." + d):
            return True
    return False


async def download_image_bytes(
    url: str,
    *,
    whitelist: Iterable[str] = DEFAULT_IMAGE_WHITELIST,
    metatube_base_url: str = "",
    allowed_base_urls: Iterable[str] = (),
    token: str = "",
    proxy: str = "",
    timeout: float = 15.0,
    http_client: Optional[httpx.AsyncClient] = None,
) -> Optional[bytes]:
    if not is_url_allowed(url, whitelist=whitelist, metatube_base_url=metatube_base_url, allowed_base_urls=allowed_base_urls):
        return None
    headers = {"User-Agent": "MovieClaw-MetaTube-Library/0.1.13"}
    if token and metatube_base_url:
        mt_host = (urlparse(metatube_base_url).hostname or "").lower()
        if mt_host and (urlparse(url).hostname or "").lower() == mt_host:
            headers["Authorization"] = f"Bearer {token}"

    owned = False
    client = http_client
    if client is None:
        kwargs = {"timeout": timeout, "follow_redirects": True}
        if proxy:
            kwargs["proxy"] = proxy
        client = httpx.AsyncClient(**kwargs)
        owned = True
    try:
        chunks = bytearray()
        async with client.stream("GET", url, headers=headers, timeout=timeout) as resp:
            if resp.status_code != 200:
                return None
            async for chunk in resp.aiter_bytes():
                chunks.extend(chunk)
                if len(chunks) > MAX_IMAGE_BYTES:
                    return None
        return bytes(chunks) if len(chunks) > 64 else None
    except httpx.HTTPError:
        return None
    finally:
        if owned:
            await client.aclose()


def normalize_fanart_jpeg(raw: bytes, *, quality: int = 88) -> Optional[bytes]:
    """校验并输出规范化的横向背景图 JPEG（宽 <= 1920，显式释放 Pillow 句柄）。"""
    try:
        with Image.open(BytesIO(raw)) as src:
            img = ImageOps.exif_transpose(src) or src
            if img.mode != "RGB":
                img = img.convert("RGB")
            if img.width > MAX_FANART_WIDTH:
                ratio = MAX_FANART_WIDTH / float(img.width)
                img = img.resize((MAX_FANART_WIDTH, max(1, round(img.height * ratio))), Image.Resampling.LANCZOS)
            buf = BytesIO()
            img.save(buf, format="JPEG", quality=quality, optimize=True)
            return buf.getvalue()
    except (UnidentifiedImageError, OSError, ValueError):
        return None


def crop_poster_jpeg(raw: bytes, *, crop_mode: str = "right", quality: int = 90) -> Optional[bytes]:
    """按 crop_mode (right / center / left / none) 裁切 2:3 竖版海报 JPEG。

    对已经偏竖版（width / height <= 0.78）的原图自动保留全图避免过度裁切。
    """
    mode = (crop_mode or "right").strip().lower()
    if mode not in ("right", "center", "left", "none"):
        mode = "right"
    try:
        with Image.open(BytesIO(raw)) as src:
            img = ImageOps.exif_transpose(src) or src
            if img.mode != "RGB":
                img = img.convert("RGB")
            w, h = img.size
            if mode != "none" and w > 0 and h > 0 and (w / float(h)) > 0.78:
                target_w = min(w, max(1, int(round(h * (2.0 / 3.0)))))
                if mode == "right":
                    left = max(0, w - target_w)
                elif mode == "left":
                    left = 0
                else:
                    left = max(0, (w - target_w) // 2)
                img = img.crop((left, 0, left + target_w, h))
            if img.height > MAX_POSTER_HEIGHT:
                ratio = MAX_POSTER_HEIGHT / float(img.height)
                img = img.resize(
                    (max(1, round(img.width * ratio)), MAX_POSTER_HEIGHT),
                    Image.Resampling.LANCZOS,
                )
            buf = BytesIO()
            img.save(buf, format="JPEG", quality=quality, optimize=True)
            return buf.getvalue()
    except (UnidentifiedImageError, OSError, ValueError):
        return None


def actor_avatar_key(canonical_name: str) -> str:
    """为规范女优名生成 URL/文件系统安全的稳定 16 位哈希键。"""
    norm = (canonical_name or "").strip().lower()
    return hashlib.sha1(norm.encode("utf-8")).hexdigest()[:16]


def crop_avatar_jpeg(raw: bytes, *, size: int = 240, quality: int = 88) -> Optional[bytes]:
    """将演员原图裁切为居上 1:1 圆形友好的正方形 JPEG 头像（默认 240×240 适配 2x 高清大图模式，偏上取景保留脸部）。"""
    target_size = max(48, min(512, int(size or 240)))
    try:
        with Image.open(BytesIO(raw)) as src:
            img = ImageOps.exif_transpose(src) or src
            if img.mode != "RGB":
                img = img.convert("RGB")
            w, h = img.size
            if w <= 0 or h <= 0:
                return None
            if w > h:
                left = max(0, (w - h) // 2)
                img = img.crop((left, 0, left + h, h))
            elif h > w:
                # 人像偏上裁切：顶部留约 12% 偏移，优先保留头部与面部
                top = min(h - w, max(0, int((h - w) * 0.12)))
                img = img.crop((0, top, w, top + w))
            img = img.resize((target_size, target_size), Image.Resampling.LANCZOS)
            buf = BytesIO()
            img.save(buf, format="JPEG", quality=quality, optimize=True)
            return buf.getvalue()
    except (UnidentifiedImageError, OSError, ValueError):
        return None


def crop_mode_to_metatube_pos(crop_mode: str) -> float:
    mapping = {"left": 0.0, "center": 0.5, "right": 1.0}
    return mapping.get((crop_mode or "right").lower(), 1.0)


class PrivateImageCache:
    """将图片缓存落盘在插件专属私有目录（全部经 MovieClaw `PLUGIN_FILES` 异步 IPC 访问）。

    在 NAS Docker 等降权运行环境中，进程外插件子进程无权直接调用 `Path.mkdir` / `open` /
    `os.replace` / `unlink` 操作宿主机目录；本类严禁任何同步直接磁盘 I/O，全部文件操作
    经 `PLUGIN_FILES` 由宿主进程提权校验并递送文件描述符。
    """

    def __init__(self, files: Any, *, subdir: str = "images", avatar_subdir: str = "avatars") -> None:
        self._files = files
        self.on_wall_change = None
        self.on_image_saved = None
        self.on_avatar_saved = None
        self._subdir = subdir
        self._avatar_subdir = avatar_subdir
        self.cache_dir: str = str(files.path("plugin", subdir))
        self.avatar_dir: str = str(files.path("plugin", avatar_subdir))

    def image_path(self, safe_id: str, kind: str, version: int) -> str:
        k = "fanart" if kind == "fanart" else "poster"
        return str(self._files.path("plugin", self._subdir, f"{safe_id}_{k}_v{int(version)}.jpg"))

    def avatar_path(self, actor_key: str) -> str:
        return str(self._files.path("plugin", self._avatar_subdir, f"{actor_key}.jpg"))

    async def save_avatar(self, actor_key: str, data: bytes) -> str:
        await self._files.makedirs(self.avatar_dir)
        target_path = self.avatar_path(actor_key)
        tmp_path = f"{target_path}.tmp"
        fh = await self._files.open(tmp_path, "wb")
        try:
            await asyncio.to_thread(fh.write, data)
        finally:
            try:
                await asyncio.to_thread(fh.close)
            except OSError:
                pass
        await self._files.rename(tmp_path, target_path)
        if self.on_avatar_saved:
            self.on_avatar_saved(actor_key)
        elif self.on_wall_change:
            self.on_wall_change()
        return target_path

    async def read_avatar(self, actor_key: str) -> Optional[bytes]:
        target_path = self.avatar_path(actor_key)
        try:
            fh = await self._files.open(target_path, "rb")
        except (FileNotFoundError, PermissionError, OSError, ValueError):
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

    async def avatar_exists(self, actor_key: str) -> bool:
        try:
            return bool(await self._files.exists(self.avatar_path(actor_key)))
        except (FileNotFoundError, PermissionError, OSError, ValueError):
            return False

    async def list_cached_avatars(self) -> set[str]:
        """单次 PLUGIN_FILES.listdir 获取已缓存演员头像键集合，避免逐演员 N+1 exists IPC。"""
        try:
            names = await self._files.listdir(self.avatar_dir)
        except (FileNotFoundError, PermissionError, OSError, ValueError):
            return set()
        return {n[:-4] for n in names if isinstance(n, str) and n.endswith(".jpg") and len(n) > 4}

    async def save(self, safe_id: str, kind: str, version: int, data: bytes) -> str:
        await self._files.makedirs(self.cache_dir)
        target_path = self.image_path(safe_id, kind, version)
        tmp_path = f"{target_path}.tmp"
        fh = await self._files.open(tmp_path, "wb")
        try:
            await asyncio.to_thread(fh.write, data)
        finally:
            try:
                await asyncio.to_thread(fh.close)
            except OSError:
                pass
        await self._files.rename(tmp_path, target_path)

        # 清理同 work_id 同类型的旧版本缓存文件
        k = "fanart" if kind == "fanart" else "poster"
        prefix = f"{safe_id}_{k}_v"
        target_name = posixpath.basename(target_path.replace("\\", "/"))
        removed_names: List[str] = []
        try:
            names = await self._files.listdir(self.cache_dir)
        except (FileNotFoundError, PermissionError, OSError):
            names = []
        for name in names:
            if name.startswith(prefix) and name.endswith(".jpg") and name != target_name:
                old_path = str(self._files.path("plugin", self._subdir, name))
                try:
                    await self._files.remove(old_path)
                    removed_names.append(name)
                except (FileNotFoundError, PermissionError, OSError):
                    pass
        if self.on_image_saved:
            self.on_image_saved(target_name, removed_names)
        elif self.on_wall_change:
            self.on_wall_change()
        return target_path

    async def read(self, safe_id: str, kind: str, version: int) -> Optional[bytes]:
        target_path = self.image_path(safe_id, kind, version)
        try:
            fh = await self._files.open(target_path, "rb")
        except (FileNotFoundError, PermissionError, OSError, ValueError):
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

    async def exists(self, safe_id: str, kind: str, version: int) -> bool:
        try:
            return bool(await self._files.exists(self.image_path(safe_id, kind, version)))
        except (FileNotFoundError, PermissionError, OSError, ValueError):
            return False

    async def list_cached_names(self) -> set[str]:
        """单次 PLUGIN_FILES.listdir 获取全部已缓存文件名集合，避免逐作品 N+1 exists IPC。"""
        try:
            return set(await self._files.listdir(self.cache_dir))
        except (FileNotFoundError, PermissionError, OSError, ValueError):
            return set()
