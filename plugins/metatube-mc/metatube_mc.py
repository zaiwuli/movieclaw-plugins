"""Administrator-only MetaTube adapter with selected-library batch scraping."""

import asyncio
import io
import secrets
import time
from datetime import UTC, datetime
from pathlib import PurePosixPath
from urllib.parse import quote, urlsplit

import httpx
from fastapi import APIRouter, HTTPException, Query, Response
from PIL import Image
from pydantic import BaseModel, Field, SecretStr, field_validator

from movieclaw_api.plugins.keys import PLUGIN_DATA, PLUGIN_FILES, PLUGIN_ROUTES
from movieclaw_sdk import Context, net, plugin
from movieclaw_sdk.ops import HOST_OPS

from metatube_core import (
    MAX_IMAGE_BYTES, MAX_JSON_BYTES, digest, exact_candidates,
    extract_number, make_nfo, normalize_number, sidecar_paths, validate_target,
)

PLUGIN_ID = "metatube-mc"
OPERATIONS = (
    "library.list", "library.get", "library.items.list", "library.items.get",
    "library.items.refresh-metadata", "jobs.show",
)


class Settings(BaseModel):
    base_url: str = Field(
        "", title="MetaTube 后端地址",
        description="必须能从 MC 容器访问；不包含 API 路径或 token",
    )
    token: SecretStr = Field(
        SecretStr(""), title="MetaTube Token", description="在此填写后端 token，敏感值由 MC 加密保存",
    )
    timeout_seconds: int = Field(60, ge=5, le=120, title="请求超时（秒）", description="单次后端请求的超时")
    download_backdrop: bool = Field(True, title="下载背景图", description="同时生成同名 fanart 图片")

    @field_validator("base_url")
    @classmethod
    def validate_url(cls, value: str) -> str:
        if not value.strip():
            return ""
        url = urlsplit(value.strip())
        if url.scheme not in {"http", "https"} or not url.hostname:
            raise ValueError("请输入 http 或 https 地址")
        if url.username or url.password or url.query or url.fragment:
            raise ValueError("地址不能包含凭据、查询或锚点")
        return value.strip().rstrip("/")


class PreviewRequest(BaseModel):
    library_id: int = Field(gt=0)
    media_item_id: int = Field(gt=0)
    file_id: int = Field(gt=0)
    number: str = Field(min_length=1, max_length=80)
    provider: str = Field(default="", max_length=100)


class RunRequest(BaseModel):
    ticket: str = Field(min_length=16, max_length=100)

class BatchRequest(BaseModel):
    library_ids: list[int] = Field(min_length=1, max_length=100)

    @field_validator("library_ids")
    @classmethod
    def positive_ids(cls, values):
        if any(value <= 0 for value in values):
            raise ValueError("媒体库 ID 必须为正整数")
        return list(dict.fromkeys(values))


def now() -> str:
    return datetime.now(UTC).isoformat()


class Adapter:
    def __init__(self, settings, ops, files, store, http, spawn):
        self.settings, self.ops, self.files, self.store = settings, ops, files, store
        self.http, self.spawn = http, spawn
        self.tickets = {}
        self.running = False
        self.stop_requested = False
        self.state = {"phase": "idle"}

    async def initialize(self):
        self.state = await self.store.get("last_run", default={"phase": "idle"})
        if self.state.get("phase") in {"running", "writing", "refreshing", "batch_running"}:
            self.state.update(phase="interrupted", message="插件重启中断了任务；已写文件保留，重新预览后可核验重试")
            await self.store.set("last_run", self.state)

    async def library(self, library_id):
        library = await self.ops.call("library.get", {"library_id": library_id})
        if library.get("id") != library_id:
            raise ValueError("宿主返回的媒体库 ID 不一致")
        if library.get("kind") != "video" or library.get("source") != "local":
            raise ValueError("仅支持其他库（video + local）")
        return library

    async def target(self, item_id, file_id, library_id):
        library = await self.library(library_id)
        detail = await self.ops.call(
            "library.items.get", {"library_id": library_id, "media_item_id": item_id},
        )
        return validate_target(library, detail, file_id)

    def require_config(self):
        if not self.settings.base_url:
            raise ValueError("请先在 MC 插件设置中填写 MetaTube 后端地址")
        if not self.settings.token.get_secret_value():
            raise ValueError("请先在 MC 插件设置中填写 MetaTube Token")

    async def fetch(self, path, *, image=False, params=None):
        self.require_config()
        limit = MAX_IMAGE_BYTES if image else MAX_JSON_BYTES
        try:
            async with self.http.stream(
                "GET", self.settings.base_url + path, params=params,
                headers={"Authorization": "Bearer " + self.settings.token.get_secret_value()},
            ) as response:
                if response.status_code != 200:
                    raise ValueError(f"MetaTube 返回 HTTP {response.status_code}")
                chunks, size = [], 0
                async for chunk in response.aiter_bytes():
                    size += len(chunk)
                    if size > limit:
                        raise ValueError("后端响应超过安全大小限制")
                    chunks.append(chunk)
                data = b"".join(chunks)
                if image:
                    if "image/jpeg" not in response.headers.get("content-type", "").lower():
                        raise ValueError("图片接口没有返回 JPEG")
                    await asyncio.to_thread(self.check_image, data)
                    return data
                import json
                result = json.loads(data)
                if not isinstance(result, dict) or result.get("error") or "data" not in result:
                    raise ValueError("MetaTube 响应格式不正确")
                return result["data"]
        except httpx.HTTPError:
            raise ValueError("无法连接 MetaTube 或请求超时，请检查容器网络和后端地址") from None

    @staticmethod
    def check_image(data):
        with Image.open(io.BytesIO(data)) as image:
            if image.format != "JPEG" or image.width * image.height > 40_000_000:
                raise ValueError("图片格式或像素大小超出限制")
            image.verify()

    async def preview(self, request):
        file = await self.target(request.media_item_id, request.file_id, request.library_id)
        number = request.number.strip()
        results = await self.fetch("/v1/movies/search", params={"q": number})
        if not isinstance(results, list):
            raise ValueError("搜索结果不是列表")
        matches = exact_candidates(results, number)
        if not matches:
            raise ValueError("没有番号完全一致的候选，请检查编号")
        matches.sort(key=lambda row: (row["provider"] != "JavBus", str(row["provider"]), str(row["id"])))
        selected = next(
            (row for row in matches if not request.provider or row["provider"] == request.provider), None,
        )
        if selected is None:
            raise ValueError("所选来源不在此次精确匹配结果中")
        provider, ident = quote(str(selected["provider"]), safe=""), quote(str(selected["id"]), safe="")
        info = await self.fetch(f"/v1/movies/{provider}/{ident}")
        if not isinstance(info, dict) or normalize_number(str(info.get("number", ""))) != normalize_number(number):
            raise ValueError("详情番号与所选文件不一致")
        if str(info.get("provider")) != str(selected["provider"]) or str(info.get("id")) != str(selected["id"]):
            raise ValueError("后端详情的来源身份不一致")
        paths = sidecar_paths(file["file_path"])
        existing = {kind: await self.files.exists(path) for kind, path in paths.items()}
        self.tickets = {key: value for key, value in self.tickets.items() if value["expires"] > time.monotonic()}
        if len(self.tickets) >= 100:
            raise ValueError("预览过多，请稍后重试")
        ticket = secrets.token_urlsafe(24)
        self.tickets[ticket] = {
            "expires": time.monotonic() + 900, "item_id": request.media_item_id,
            "library_id": request.library_id,
            "file_id": request.file_id, "video_path": file["file_path"],
            "info": info, "paths": paths, "provider": provider, "ident": ident,
        }
        warnings = []
        if not info.get("summary"):
            warnings.append("此来源没有简介，将留空")
        if not info.get("actors"):
            warnings.append("此来源没有演员资料，将留空")
        if any(existing.values()):
            warnings.append("检测到已有旁挂文件；只复用本插件已记录且内容一致的文件，其余拒绝写入")
        return {
            "ticket": ticket, "title": info.get("title", ""), "number": info.get("number"),
            "provider": info["provider"], "release_date": info.get("release_date"),
            "actor_count": len(info.get("actors") or []), "paths": paths,
            "existing": existing, "cloud": bool(file.get("cloud") and not file["cloud"].get("local")),
            "candidates": [{"provider": r["provider"], "number": r["number"]} for r in matches],
            "warnings": warnings,
            "poster": f"/api/v1/plugins/{PLUGIN_ID}/image?ticket={ticket}&kind=primary",
        }

    def ticket(self, key):
        result = self.tickets.get(key)
        if result is None or result["expires"] < time.monotonic():
            raise ValueError("预览已失效，请重新预览")
        return result

    async def save_state(self, **values):
        self.state.update(values, updated_at=now())
        await self.store.set("last_run", self.state)

    async def read_hash(self, path):
        handle = await self.files.open(path, "rb")
        try:
            data = await asyncio.to_thread(handle.read, MAX_IMAGE_BYTES + 1)
            return digest(data)
        finally:
            await asyncio.to_thread(handle.close)

    async def write_sidecars(self, plan, content):
        key = f"written:{plan['file_id']}"
        previous = await self.store.get(key, default={})
        hashes = {plan["paths"][kind]: digest(data) for kind, data in content.items()}
        # Preflight all destinations before creating any files; never replace external data.
        for path, expected in hashes.items():
            if await self.files.exists(path):
                if previous.get(path) != expected or await self.read_hash(path) != expected:
                    raise ValueError(f"已有文件不属于本次可复用资料，未覆盖：{path}")
        await self.store.set(key, hashes)
        for kind, data in content.items():
            path = plan["paths"][kind]
            if await self.files.exists(path):
                if await self.read_hash(path) != hashes[path]:
                    raise ValueError("写入前文件已发生变化，任务停止")
                continue
            await self.files.makedirs(str(PurePosixPath(path).parent))
            handle = await self.files.open(path, "ab")
            try:
                await asyncio.to_thread(self.write_empty_file, handle, data)
            finally:
                await asyncio.to_thread(handle.close)

    @staticmethod
    def write_empty_file(handle, data):
        # MC 0.42 process RPC lacks exclusive creation. Never truncate or append to data.
        import os
        if os.name == "posix":
            import fcntl
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        if os.fstat(handle.fileno()).st_size:
            raise ValueError("写入前文件已出现内容，任务停止，未覆盖或追加")
        handle.write(data)
        handle.flush()

    async def execute(self, plan, *, batch=False):
        try:
            library_id = plan["library_id"]
            file = await self.target(plan["item_id"], plan["file_id"], library_id)
            if file["file_path"] != plan["video_path"]:
                raise ValueError("文件路径已变化，请重新预览")
            info = plan["info"]
            content = {"nfo": make_nfo(info)}
            prefix = f"/{plan['provider']}/{plan['ident']}"
            content["poster"] = await self.fetch("/v1/images/primary" + prefix, image=True)
            if self.settings.download_backdrop:
                content["backdrop"] = await self.fetch("/v1/images/backdrop" + prefix, image=True)
            await self.save_state(phase="writing", message="正在写入旁挂文件")
            await self.write_sidecars(plan, content)
            await self.save_state(phase="refreshing", message="旁挂已保存，等待 MC 重读")
            job = await self.ops.call(
                "library.items.refresh-metadata",
                {"library_id": library_id, "media_item_id": plan["item_id"]},
            )
            job_id = job.get("job_id")
            await self.save_state(job_id=job_id)
            terminal = None
            for _ in range(90):
                if not job_id:
                    break
                current = await self.ops.call("jobs.show", {"job_id": job_id})
                state = current.get("status") or current.get("job", {}).get("status")
                if state in {"succeeded", "completed", "success", "done", "failed", "cancelled", "blocked"}:
                    terminal = state
                    break
                await asyncio.sleep(2)
            if terminal in {"failed", "cancelled", "blocked"}:
                raise ValueError(f"旁挂已保存，但 MC 刷新任务状态为 {terminal}")
            detail = await self.ops.call(
                "library.items.get", {"library_id": library_id, "media_item_id": plan["item_id"]},
            )
            good = (
                terminal is not None and detail.get("title") == info["title"]
                and bool(detail.get("poster_url")) and bool(detail.get("local_meta"))
                and (not self.settings.download_backdrop or bool(detail.get("backdrop_url")))
            )
            refreshed = validate_target(
                await self.library(library_id),
                detail, plan["file_id"],
            )
            if file.get("cloud") and not file["cloud"].get("local"):
                good = good and bool(refreshed.get("cloud")) and not refreshed["cloud"].get("local")
            await self.save_state(
                phase="succeeded" if good else "needs_check",
                message="MC 已重读标题、元数据与图片" if good else "旁挂已保存，请检查 MC 刷新任务和条目展示",
                paths=[plan["paths"][kind] for kind in content],
                detail_url=f"/library/{library_id}/item/{plan['item_id']}",
            )
        except asyncio.CancelledError:
            await self.save_state(phase="interrupted", message="任务已中断，已有旁挂保留")
            raise
        except Exception as error:
            # Do not serialize request objects, credentials, or remote response bodies.
            message = str(error) if isinstance(error, (ValueError, FileExistsError)) else type(error).__name__
            await self.save_state(phase="failed", message=message[:800])
        finally:
            if not batch:
                self.running = False

    async def start_batch(self, library_ids):
        if self.running:
            raise ValueError("已有任务在运行")
        self.require_config()
        for library_id in library_ids:
            await self.library(library_id)
        # Recheck after awaits so simultaneous starts cannot both claim the worker.
        if self.running:
            raise ValueError("已有任务在运行")
        self.running, self.stop_requested = True, False
        self.state = {
            "phase": "batch_running", "library_ids": library_ids, "started_at": now(),
            "processed": 0, "succeeded": 0, "failed": 0, "skipped": 0, "needs_check": 0,
            "errors": [], "message": "正在扫描选定库",
        }
        try:
            await self.store.set("last_run", self.state)
            self.spawn(self.batch(library_ids), name="batch-scrape")
        except BaseException:
            self.running = False
            raise
        return self.state

    async def batch(self, library_ids):
        try:
            for library_id in library_ids:
                offset = 0
                inventory = []
                while not self.stop_requested:
                    rows = await self.ops.call("library.items.list", {
                        "library_id": library_id, "limit": 30, "offset": offset,
                    })
                    if not isinstance(rows, list):
                        raise ValueError("宿主条目列表格式不正确")
                    inventory.extend(rows)
                    if len(rows) < 30:
                        break
                    offset += len(rows)
                # Snapshot IDs before changing titles, which can reorder host pagination.
                for row in inventory:
                    if self.stop_requested:
                        break
                    item_id = row["media_item_id"]
                    try:
                        detail = await self.ops.call("library.items.get", {
                            "library_id": library_id, "media_item_id": item_id,
                        })
                        for file in detail.get("files", []):
                            if self.stop_requested:
                                break
                            number = extract_number(file.get("file_name") or PurePosixPath(file["file_path"]).name)
                            if not number:
                                self.state["skipped"] += 1
                                continue
                            await self.save_state(
                                phase="batch_running", library_id=library_id,
                                media_item_id=item_id, number=number, message=f"正在处理 {number}",
                            )
                            try:
                                preview = await self.preview(PreviewRequest(
                                    library_id=library_id, media_item_id=item_id,
                                    file_id=file["id"], number=number,
                                ))
                                plan = self.tickets.pop(preview["ticket"])
                                await self.execute(plan, batch=True)
                                outcome = self.state["phase"]
                                self.state[outcome if outcome in {"succeeded", "needs_check"} else "failed"] += 1
                                if outcome == "failed":
                                    self.record_error(library_id, item_id, self.state["message"])
                            except Exception as error:
                                self.state["failed"] += 1
                                self.record_error(library_id, item_id, error)
                            self.state["processed"] += 1
                    except Exception as error:
                        self.state["failed"] += 1
                        self.record_error(library_id, item_id, error)
                    await self.save_state(phase="batch_running", message="继续扫描")
                if self.stop_requested:
                    break
            await self.save_state(
                phase="stopped" if self.stop_requested else "completed",
                message="已停止，已写资料保留" if self.stop_requested else "选定库处理完成",
            )
        except asyncio.CancelledError:
            await self.save_state(phase="interrupted", message="批量任务中断，已写资料保留")
            raise
        except Exception as error:
            self.record_error(0, 0, error)
            await self.save_state(phase="failed", message="批量任务失败，请查看错误记录")
        finally:
            self.running = False

    def record_error(self, library_id, item_id, error):
        message = str(error) if isinstance(error, (str, ValueError, FileExistsError)) else type(error).__name__
        self.state["errors"] = (self.state.get("errors", []) + [
            {"library_id": library_id, "media_item_id": item_id, "message": message[:800]}
        ])[-50:]

    async def start(self, ticket):
        if self.running:
            raise ValueError("已有任务在运行")
        plan = dict(self.ticket(ticket))
        self.running = True
        self.state = {
            "phase": "running", "file_id": plan["file_id"], "media_item_id": plan["item_id"],
            "number": plan["info"]["number"], "message": "正在取得元数据图片", "started_at": now(),
        }
        try:
            await self.store.set("last_run", self.state)
            self.spawn(self.execute(plan), name="manual-scrape")
        except BaseException:
            self.running = False
            raise
        return self.state


@plugin(
    PLUGIN_ID, title="MetaTube 刮削", config=Settings,
    inject=(HOST_OPS, PLUGIN_FILES, PLUGIN_DATA, PLUGIN_ROUTES), permissions=OPERATIONS,
)
async def apply(ctx: Context) -> None:
    settings = ctx.config if isinstance(ctx.config, Settings) else Settings.model_validate(ctx.config or {})
    http = httpx.AsyncClient(
        transport=net.http_transport(PLUGIN_ID), timeout=settings.timeout_seconds,
        follow_redirects=False, trust_env=False,
    )
    ctx.effect(http.aclose)
    adapter = Adapter(
        settings, await ctx.use(HOST_OPS).client(ctx), ctx.use(PLUGIN_FILES).scoped(ctx),
        ctx.use(PLUGIN_DATA).scoped(ctx), http, ctx.task,
    )
    await adapter.initialize()
    router = APIRouter()

    @router.get("/status", operation_id="plugins.metatube-mc.status", summary="刮削状态")
    async def status() -> dict:
        return {
            "configured": bool(settings.base_url and settings.token.get_secret_value()),
            "running": adapter.running, "last_run": adapter.state,
        }

    @router.get("/libraries", operation_id="plugins.metatube-mc.libraries", summary="可刮削媒体库")
    async def libraries() -> dict:
        rows = await adapter.ops.call("library.list", {})
        return {"libraries": [
            {"id": row["id"], "name": row["name"]} for row in rows
            if row.get("kind") == "video" and row.get("source") == "local"
        ]}

    @router.post("/batch", operation_id="plugins.metatube-mc.batch", summary="开始选定库自动刮削")
    async def batch(request: BatchRequest) -> dict:
        try:
            return await adapter.start_batch(request.library_ids)
        except ValueError as error:
            raise HTTPException(409, str(error)) from None

    @router.post("/stop", operation_id="plugins.metatube-mc.stop", summary="停止批量刮削")
    async def stop() -> dict:
        adapter.stop_requested = True
        return {"message": "将在当前文件处理完成后停止"}

    @router.get("/items", operation_id="plugins.metatube-mc.items", summary="库内文件")
    async def items(library_id: int = Query(..., gt=0), offset: int = Query(0, ge=0)) -> dict:
        await adapter.library(library_id)
        rows = await adapter.ops.call(
            "library.items.list", {"library_id": library_id, "limit": 30, "offset": offset},
        )
        if not isinstance(rows, list):
            raise HTTPException(502, "宿主条目列表格式不正确")
        return {"items": rows, "offset": offset, "has_more": len(rows) == 30}

    @router.get("/files", operation_id="plugins.metatube-mc.files", summary="条目文件")
    async def files(library_id: int = Query(..., gt=0), media_item_id: int = Query(..., gt=0)) -> dict:
        await adapter.library(library_id)
        detail = await adapter.ops.call(
            "library.items.get", {"library_id": library_id, "media_item_id": media_item_id},
        )
        return {"files": [
            {**row, "number": extract_number(row.get("file_name", ""))}
            for row in detail.get("files", [])
        ]}

    @router.post("/preview", operation_id="plugins.metatube-mc.preview", summary="预览刮削")
    async def preview(request: PreviewRequest) -> dict:
        try:
            return await adapter.preview(request)
        except ValueError as error:
            raise HTTPException(400, str(error)) from None

    @router.get("/image", operation_id="plugins.metatube-mc.image", summary="预览海报")
    async def image(ticket: str, kind: str = Query("primary", pattern="^(primary|backdrop)$")) -> Response:
        try:
            plan = adapter.ticket(ticket)
            data = await adapter.fetch(f"/v1/images/{kind}/{plan['provider']}/{plan['ident']}", image=True)
            return Response(data, media_type="image/jpeg", headers={"Cache-Control": "no-store"})
        except ValueError as error:
            raise HTTPException(400, str(error)) from None

    @router.post("/run", operation_id="plugins.metatube-mc.run", summary="写入并刷新")
    async def run(request: RunRequest) -> dict:
        try:
            return await adapter.start(request.ticket)
        except ValueError as error:
            raise HTTPException(409, str(error)) from None

    ctx.use(PLUGIN_ROUTES).mount(ctx, router)
