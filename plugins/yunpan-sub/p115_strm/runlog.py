"""运行事件日志（环形缓冲，面板「运行日志」栏展示）。

集中收录各环节的关键事件与失败原因（登录/同步/上传/配置），
方便在面板单独的日志栏里一眼发现问题。写入尽力而为，永不影响主流程。
"""
import asyncio
import json
import re
import time
from weakref import WeakKeyDictionary

_LOCKS = WeakKeyDictionary()
MAX_BYTES = 60 * 1024


def redact(text):
    text = re.sub(r'(?i)https?://[^\s]+', '[链接]', str(text))
    return re.sub(r'(?i)(cookie|uid|cid|seid|kid|pickcode|提取码|receive_code|password|token|sig)\s*[:：= ]+.*', r'\1=[已隐藏]', text)


MAX_ENTRIES = 100
LEVELS = ('info', 'warn', 'error')


async def log_event(store, level, source, message):
    """追加一条运行事件；level: info/warn/error，source: 登录/同步/上传/配置/系统/播放/115事件。"""
    if level not in LEVELS:
        level = 'info'
    try:
        loop = asyncio.get_running_loop()
        lock = _LOCKS.setdefault(loop, {}).setdefault(id(store), asyncio.Lock())
        async with lock:
            rows = await store.get('runtime-log', default=[]) or []
            rows.append({'time': time.strftime('%Y-%m-%d %H:%M:%S'),
                         'level': level, 'source': redact(source)[:24],
                         'message': redact(message)[:400]})
            # Budget for both UTF-8 and stores using JSON ASCII escapes.
            size = 2
            retained = []
            for row in reversed(rows[-MAX_ENTRIES:]):
                size += len(json.dumps(row).encode()) + 2
                if size > MAX_BYTES:
                    break
                retained.append(row)
            await store.set('runtime-log', retained[::-1])
    except Exception:
        pass
