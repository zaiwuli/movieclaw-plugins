import asyncio
import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import httpx
from PIL import Image
from metatube_core import digest
from metatube_mc import Adapter, Settings


class MemoryStore:
    def __init__(self):
        self.values = {}

    async def get(self, key, default=None):
        return self.values.get(key, default)

    async def set(self, key, value):
        self.values[key] = value


class LocalFiles:
    async def exists(self, path):
        return Path(path).exists()

    async def open(self, path, mode):
        if mode not in {"rb", "wb", "ab", "r+b", "w+b", "a+b"}:
            raise ValueError(f"不支持的打开模式：{mode}")
        return open(path, mode)

    async def makedirs(self, path):
        Path(path).mkdir(parents=True, exist_ok=True)


class AdapterTests(unittest.IsolatedAsyncioTestCase):
    def adapter(self, http=None):
        return Adapter(Settings(base_url="http://example.test", token="test"), None, LocalFiles(), MemoryStore(), http, None)

    def test_backend_has_no_default(self):
        self.assertEqual(Settings().base_url, "")
        adapter = self.adapter()
        adapter.settings = Settings(token="test")
        with self.assertRaises(ValueError):
            adapter.require_config()

    async def test_batch_multiple_libraries_and_failures(self):
        adapter = self.adapter()
        class Ops:
            async def call(self, operation, args):
                if operation == "library.get":
                    return {"id": args["library_id"], "kind": "video", "source": "local"}
                if operation == "library.items.list":
                    return [{"media_item_id": args["library_id"]}]
                if operation == "library.items.get":
                    return {"files": [
                        {"id": 1, "file_name": "holiday.mp4"},
                        {"id": 2, "file_name": "ABC-123.mp4"},
                    ]}
                raise AssertionError(operation)
        adapter.ops = Ops()
        async def preview(request):
            if request.library_id == 2:
                raise ValueError("no exact match")
            adapter.tickets["test"] = {"library_id": request.library_id}
            return {"ticket": "test"}
        async def execute(plan, *, batch=False):
            self.assertTrue(batch)
            self.assertTrue(adapter.running)
            adapter.state["phase"] = "succeeded"
        adapter.preview, adapter.execute = preview, execute
        tasks = []
        adapter.spawn = lambda coroutine, **kwargs: tasks.append(asyncio.create_task(coroutine))
        await adapter.start_batch([1, 2])
        with self.assertRaises(ValueError):
            await adapter.start_batch([3])
        await tasks[0]
        self.assertEqual(adapter.state["phase"], "completed")
        self.assertEqual(adapter.state["succeeded"], 1)
        self.assertEqual(adapter.state["failed"], 1)
        self.assertEqual(adapter.state["skipped"], 2)
        self.assertFalse(adapter.running)

    async def test_batch_stop_before_scan(self):
        adapter = self.adapter()
        adapter.running = True
        adapter.stop_requested = True
        await adapter.batch([1])
        self.assertEqual(adapter.state["phase"], "stopped")
        self.assertFalse(adapter.running)

    async def test_no_overwrite_and_idempotency(self):
        with tempfile.TemporaryDirectory() as directory:
            nfo = str(Path(directory) / "video.nfo")
            poster = str(Path(directory) / "video-poster.jpg")
            plan = {"file_id": 1, "paths": {"nfo": nfo, "poster": poster}}
            adapter = self.adapter()
            Path(poster).write_bytes(b"external")
            with self.assertRaises(ValueError):
                await adapter.write_sidecars(plan, {"nfo": b"nfo", "poster": b"image"})
            self.assertFalse(Path(nfo).exists())
            self.assertEqual(Path(poster).read_bytes(), b"external")
            plan["paths"]["poster"] = str(Path(directory) / "own.jpg")
            await adapter.write_sidecars(plan, {"nfo": b"nfo", "poster": b"image"})
            await adapter.write_sidecars(plan, {"nfo": b"nfo", "poster": b"image"})
            Path(nfo).write_bytes(b"modified")
            with self.assertRaises(ValueError):
                await adapter.write_sidecars(plan, {"nfo": b"nfo", "poster": b"image"})
            self.assertEqual(Path(nfo).read_bytes(), b"modified")

    async def test_http_limits_and_auth(self):
        def handler(request):
            self.assertEqual(request.headers["Authorization"], "Bearer test")
            return httpx.Response(200, json={"data": {"app": "metatube"}})
        async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
            self.assertEqual((await self.adapter(client).fetch("/"))["app"], "metatube")

    async def test_file_appearing_during_open_is_not_modified(self):
        with tempfile.TemporaryDirectory() as directory:
            path = str(Path(directory) / "video.nfo")
            class RacingFiles(LocalFiles):
                async def open(self, target, mode):
                    if mode == "ab":
                        Path(target).write_bytes(b"external")
                    return await super().open(target, mode)
            adapter = self.adapter()
            adapter.files = RacingFiles()
            with self.assertRaises(ValueError):
                await adapter.write_sidecars(
                    {"file_id": 1, "paths": {"nfo": path}}, {"nfo": b"ours"}
                )
            self.assertEqual(Path(path).read_bytes(), b"external")

    async def test_reject_bad_image(self):
        with self.assertRaises(Exception):
            Adapter.check_image(b"not jpeg")
        stream = io.BytesIO()
        Image.new("RGB", (10, 10)).save(stream, format="JPEG")
        Adapter.check_image(stream.getvalue())

    async def test_restore_interrupted(self):
        adapter = self.adapter()
        await adapter.store.set("last_run", {"phase": "writing"})
        await adapter.initialize()
        self.assertEqual(adapter.state["phase"], "interrupted")

    async def test_failure_releases_busy(self):
        adapter = self.adapter()
        adapter.running = True
        async def missing(*args):
            raise ValueError("missing")
        adapter.target = missing
        await adapter.execute({"library_id": 19, "item_id": 1, "file_id": 2})
        self.assertFalse(adapter.running)
        self.assertEqual(adapter.state["phase"], "failed")

    async def test_full_manual_flow_with_fake_host(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).as_posix()
            path = root + "/.movieclaw-cloud/1/test/ABC-123.mp4"
            file = {"id": 1, "file_path": path, "state": "in_place",
                    "cloud": {"local": False, "state": "verified"}}
            library = {"id": 19, "kind": "video", "source": "local", "root_paths": [root]}
            detail = {"kind": "video", "source": "local", "files": [file]}
            image = io.BytesIO()
            Image.new("RGB", (12, 16)).save(image, format="JPEG")
            class Ops:
                async def call(self, operation, args):
                    if operation == "library.get":
                        return library
                    if operation == "library.items.get":
                        return detail
                    if operation == "library.items.refresh-metadata":
                        detail.update(title="Example", local_meta={"plot": ""},
                                      poster_url="/poster", backdrop_url="/backdrop")
                        return {"job_id": "test"}
                    if operation == "jobs.show":
                        return {"status": "succeeded"}
                    raise AssertionError(operation)
            adapter = self.adapter()
            adapter.ops = Ops()
            async def fetch(route, **kwargs):
                return image.getvalue()
            adapter.fetch = fetch
            from metatube_core import sidecar_paths
            # Windows temp paths are not NAS POSIX paths; path policy is tested separately.
            with patch("metatube_mc.validate_target", return_value=file):
                await adapter.execute({
                    "library_id": 19, "item_id": 1, "file_id": 1, "video_path": path,
                    "info": {"title": "Example", "number": "ABC-123"},
                    "provider": "Test", "ident": "ABC-123", "paths": sidecar_paths(path),
                })
            self.assertEqual(adapter.state["phase"], "succeeded")
            self.assertFalse(Path(path).exists())
            self.assertTrue(Path(path).with_suffix(".nfo").exists())
            self.assertFalse(file["cloud"]["local"])
