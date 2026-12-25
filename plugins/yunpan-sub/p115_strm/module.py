"""Merged 115 STRM library backend module (ported from p115-library v2.8.3).

Mounted inside yunpan-sub so Media Center runs as a single self-contained
plugin with zero runtime dependency on p115-library, while preserving 100%
compatibility for existing p115-library `.strm` files via a reversible legacy
public `/play/{fid}` route.
"""
import asyncio
import json
from functools import wraps
import logging
import re
import time
from collections import Counter
from datetime import datetime
from pathlib import PurePosixPath
from urllib.parse import parse_qs, urlsplit

import httpx
from fastapi import APIRouter, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.routing import APIRoute
from fastapi.responses import RedirectResponse, Response, StreamingResponse
from pydantic import BaseModel, Field, SecretStr, ValidationError, field_validator, model_validator

from .cronexpr import Cron
from .drive_api import DEFAULT_PLUGIN_ID, Drive, DriveError, http_transport, rebase_url, cdn_headers, trusted_cdn, valid_cookie
from .life_strm import LifeSTRM, mapping_specs
from .login import DEVICES, Login, RETIRED_DEVICES, mint_ua
from .prefetch import Prefetcher
from .runlog import log_event
from .share_playback import SharePlayback
from .share_strm import parse_share_url, share_mapping_specs, share_scope_key
from .sync_engine import scope_key, store_set_retry

OPS = ('library.scan.start', 'library.list')

DEFAULT_SUFFIXES = 'mkv,mp4,avi,mov,m4v,ts,m2ts,wmv,flv,webm,mpg,mpeg,iso'


def fmt_size(n):
    if n >= 1024 ** 3:
        return '%.1f GB' % (n / 1024 ** 3)
    if n >= 1024 ** 2:
        return '%.1f MB' % (n / 1024 ** 2)
    if n >= 1024:
        return '%.1f KB' % (n / 1024)
    return '%d B' % n


class SafeRoute(APIRoute):
    def get_route_handler(self):
        handler = super().get_route_handler()

        async def dispatch(request):
            try:
                return await handler(request)
            except RequestValidationError:
                raise HTTPException(422, '参数格式或范围错误') from None
            except (DriveError, httpx.HTTPError, OSError):
                raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None

        return dispatch


class Settings(BaseModel):
    strm_directory: str = Field(
        '',
        title='本地 STRM 生成目录',
        description='115 媒体库 CID 中的视频按相对目录生成到这里；填写容器内路径，必须在已授权的媒体库范围内，与整理目录分开。留空关闭自动生成。',
    )
    life_events: bool = Field(
        True,
        title='监控 115 生活操作事件',
        description='监测网盘的上传/移动/接收/新建目录/删除/改名等操作事件并即时触发目录核对（浏览类事件忽略）；任何设备上传或移动文件到监控库都会立即生成 STRM。不依赖事件完整性，定时增量兜底。',
    )
    life_interval: int = Field(60, ge=30, le=3600, title='生活事件检查间隔（秒）')
    sync_cron: str = Field(
        '*/20 8-23 * * *',
        title='增量同步 cron 表达式',
        description='5 段式（分 时 日 月 周），到点执行一次完整增量核对；115 生活事件会即时触发，不依赖该表达式。控制台「数据同步 → 增量同步」可预览最近 5 次运行时间。',
    )
    scan_strategy: str = Field(
        'fast',
        title='网盘扫描方式',
        description='fast=极速扫描（2.7.0 默认）：整棵目录树一次性分页列出全部文件（每页 1150 条）+ 目录树接口一次取全部子目录，5 万文件约 50 次请求；不可用时自动退回逐目录扫描。legacy=逐目录扫描（旧方式，每个目录至少一次请求，大库很慢，仅供排查）。',
    )

    @field_validator('scan_strategy')
    @classmethod
    def scan_strategy_ok(cls, v):
        if v not in ('fast', 'legacy'):
            raise ValueError('扫描方式仅支持 fast 或 legacy')
        return v

    sync_mode: str = Field(
        'normal',
        title='同步模式',
        description='normal=普通模式：校验已有 STRM 内容；fast=快速模式：信任同步记录，跳过未变化文件的内容校验。',
    )
    strm_link_format: str = Field(
        'pick_code',
        title='STRM 直连格式',
        description='pick_code=仅播放地址；pick_code_name=地址后追加 ?/文件名，便于播放器识别名称。',
    )
    strm_base_url: str = Field(
        '',
        title='STRM 直连地址（可选，外网用）',
        description='留空=按当前访问地址自动签发；填写后 STRM 内播放地址改用该地址开头（如外网域名 http://www.example.com:9577），地址必须能路由回本 MovieClaw 服务，路径与签名保持不变。',
    )
    strm_keep_suffix: bool = Field(
        False,
        title='STRM 保留文件后缀',
        description='开启后生成「影片.mkv.strm」，关闭生成「影片.strm」；切换后旧命名的 STRM 按清理策略处理。',
    )
    strm_exist_policy: str = Field(
        'overwrite',
        title='STRM 本地存在时',
        description='overwrite=覆盖生成（仅限插件生成且未被手工修改的文件）；skip=直接跳过。用户改过的文件两种模式都不覆盖。',
    )
    strm_conflict_policy: str = Field(
        'auto',
        title='同名 STRM 冲突时（已固定为保留较大）',
        description='同一目录两个不同格式的同名视频（如 X.mkv 与 X.mp4）生成同一个 STRM 时，固定保留体积较大的那个；如需两个都保留，请开启「STRM 保留文件后缀」。',
    )
    video_suffixes: str = Field(
        DEFAULT_SUFFIXES,
        title='视频文件后缀',
        description='逗号分隔；网盘核对按此识别视频。',
    )
    min_video_mb: int = Field(
        0,
        ge=0,
        le=1048576,
        title='最小视频体积（MB）',
        description='小于该体积的视频不生成 STRM；0 表示不限制。',
    )
    sidecar_sync: bool = Field(
        True,
        title='同步图片/NFO/字幕',
        description='视频所在目录、其各级上级目录（剧集/季/合集层）及 extrafanart / extrathumbs 里的 .nfo/.jpg/.jpeg/.png/.webp/.tbn 与字幕，经 115 直链下载到 STRM 目录对应位置，单文件最大 20MB；不含视频的目录不同步；随扫描边下载。',
    )
    strm_cleanup: bool = Field(
        False,
        title='清理网盘已删除的 STRM',
        description='核对确认网盘中已删除的视频后，删除插件生成且未被修改的 .strm 与附属文件；网盘文件重新出现后会自动重建。默认关闭，保持只增不删。',
    )
    mappings: str = Field(
        '',
        title='多目录映射列表（可选）',
        description='JSON 数组，每条 {"name":"电影","cloud_cid":"123","strm_directory":"/media/strm/movies"}；填写后忽略上方单目录配置，可把多个 115 目录分别同步到多个本地 STRM 目录。',
    )
    share_mappings: str = Field('', title='分享 STRM 映射列表')
    share_receive_cid: str = Field('', title='分享临时接收目录 CID')
    share_cleanup_days: int = Field(0, ge=0, le=365, title='临时接收保留天数（旧字段，兼容保留）')
    share_cleanup_hours: int = Field(0, ge=0, le=8760, title='临时接收保留时长（小时，0 关闭）')
    share_sync_interval_hours: int = Field(0, ge=0, le=168, title='分享同步间隔（小时，0 仅手动）')
    share_sidecar_mode: str = Field(
        'subtitles',
        title='分享附属文件策略',
        description='none=仅生成 STRM（极速，海报与 NFO 交给 MovieClaw 刮削）；subtitles=仅同步外挂字幕（默认推荐）；all=同步全部图片/NFO/字幕。',
    )

    @field_validator('share_sidecar_mode')
    @classmethod
    def share_sidecar_mode_ok(cls, v):
        if v not in ('none', 'subtitles', 'all'):
            raise ValueError('分享附属文件策略仅支持 none、subtitles 或 all')
        return v

    @field_validator('share_mappings')
    @classmethod
    def share_mappings_ok(cls, v):
        rows = share_mapping_specs(v)
        return json.dumps(rows, ensure_ascii=False) if rows else ''

    @model_validator(mode='after')
    def distinct_roots(self):
        specs = []
        try:
            specs = mapping_specs(self.mappings)
        except ValueError:
            specs = []
        roots = [d for d in (self.strm_directory,) if d]
        roots += [s['strm_directory'] for s in specs]
        for s in share_mapping_specs(self.share_mappings):
            roots.append(s['strm_directory'])
            if s.get('tv_strm_directory'):
                roots.append(s['tv_strm_directory'])
        roots = ['/' + r.lstrip('/') for r in roots]
        if self.share_receive_cid and self.share_receive_cid in {'0', self.cloud_cid, *(s['cloud_cid'] for s in specs)}:
            raise ValueError('请使用独立的临时接收目录，不能使用根目录或媒体库 CID')
        for i, a in enumerate(roots):
            for b in roots[i + 1:]:
                pa, pb = PurePosixPath(a), PurePosixPath(b)
                if pa.is_relative_to(pb) or pb.is_relative_to(pa):
                    raise ValueError('单目录与各映射目录必须分开，不能相同或嵌套：' + a + ' 与 ' + b)
        return self

    @field_validator('sync_mode')
    @classmethod
    def mode_ok(cls, v):
        if v not in ('normal', 'fast'):
            raise ValueError('同步模式仅支持 normal 或 fast')
        return v

    @field_validator('strm_link_format')
    @classmethod
    def link_format_ok(cls, v):
        if v not in ('pick_code', 'pick_code_name'):
            raise ValueError('直连格式仅支持 pick_code 或 pick_code_name')
        return v

    @field_validator('strm_base_url')
    @classmethod
    def base_url_ok(cls, v):
        v = v.strip().rstrip('/')
        if v:
            p = urlsplit(v)
            if (p.scheme not in ('http', 'https') or not p.hostname or p.username is not None
                    or p.port == 0 or p.query or p.fragment or p.path not in ('', '/') or any(c.isspace() for c in v)):
                raise ValueError('直连地址格式：http(s)://域名或IP[:端口]')
            v = f'{p.scheme}://{p.netloc}'
        return v

    @field_validator('strm_exist_policy')
    @classmethod
    def exist_policy_ok(cls, v):
        if v not in ('overwrite', 'skip'):
            raise ValueError('本地存在策略仅支持 overwrite 或 skip')
        return v

    @field_validator('strm_conflict_policy')
    @classmethod
    def conflict_policy_ok(cls, v):
        if v not in ('auto', 'abort'):
            raise ValueError('同名冲突策略仅支持 auto 或 abort')
        return 'auto'

    play_mode: str = Field(
        '302',
        title='STRM 播放方式',
        description='302=播放器直连 115 CDN 拉流（默认，服务器不中转视频字节）；proxy=MovieClaw 服务器中转拉流（兼容所有播放器与需附加 Cookie 的受限直链，302 播放异常时优先切换此项）。',
    )

    @field_validator('play_mode')
    @classmethod
    def play_mode_ok(cls, v):
        if v not in ('302', 'proxy'):
            raise ValueError('播放方式仅支持 302 或 proxy')
        return v

    prefetch_episodes: int = Field(
        2,
        ge=0,
        le=5,
        title='预取后续剧集直链（集）',
        description='播放剧集时，用同一播放器的 UA 提前签发后面 N 集的 115 直链并缓存到链接自身的有效期，下一集点开即播；0=关闭。只对同一文件夹里有多个视频（剧集季目录）生效，电影不受影响。',
    )
    link_cache_minutes: int = Field(
        10,
        ge=1,
        le=60,
        title='直链缓存时间（分钟）',
        description='签发的 115 直链在此时间内缓存复用：播放器拖动进度、读取字幕轨等连续请求无需逐次签发。播放中偶发直链过期报错时可调小此值。',
    )

    @field_validator('sync_cron')
    @classmethod
    def cron_ok(cls, v):
        v = ' '.join(str(v).split())
        try:
            Cron(v)
        except ValueError as e:
            raise ValueError('cron 表达式无效：' + str(e)) from None
        return v

    @field_validator('video_suffixes')
    @classmethod
    def suffixes_ok(cls, v):
        parts = [p.strip().lstrip('.').lower() for p in str(v).replace('，', ',').split(',') if p.strip()]
        if not parts:
            raise ValueError('至少保留一个视频后缀')
        for p in parts:
            if not re.fullmatch(r'[a-z0-9]{1,10}', p):
                raise ValueError('后缀只能包含字母和数字：' + p)
        return ','.join(dict.fromkeys(parts))

    @field_validator('mappings')
    @classmethod
    def mappings_ok(cls, v):
        specs = mapping_specs(v)
        return json.dumps(specs, ensure_ascii=False) if specs else ''

    cloud_cid: str = Field(
        '',
        title='115 媒体库 CID（STRM 源目录）',
        description='填写 115 网盘中要同步的目录 ID，该目录下（含子目录）的视频按相对结构生成 STRM。',
    )

    @field_validator('cloud_cid', 'share_receive_cid')
    @classmethod
    def cid_ok(cls, v):
        if v and not re.fullmatch(r'[0-9]{1,20}', v):
            raise ValueError('CID 必须为数字')
        return str(int(v)) if v else ''

    @field_validator('strm_directory')
    @classmethod
    def organized_path(cls, v):
        if v.strip() == '/':
            raise ValueError('不能使用系统根目录')
        v = v.strip().rstrip('/')
        if v and (not v.startswith('/') or '..' in v.split('/') or '\\' in v or '\x00' in v):
            raise ValueError('请填写不含 .. 的容器内绝对路径')
        return v

    cookie: SecretStr = Field(
        default_factory=lambda: SecretStr(''),
        title='115 Cookie（可选，优先使用扫码登录）',
        description='保存在宿主秘密设置；不写入 STRM 或日志。',
    )
    api_user_agent: str = Field(
        '',
        title='115 API User-Agent（高级，手动填 Cookie 时用）',
        description='115 把凭据与签发时的 User-Agent 绑定。扫码登录自动使用一致的 UA，无需填写；手动粘贴 Cookie 时请填写「获取该 Cookie 时所用浏览器/客户端的 UA」，留空则使用 Mozilla/5.0。',
    )

    @field_validator('api_user_agent')
    @classmethod
    def ua_ok(cls, v):
        v = v.strip()
        if len(v) > 400 or any(c in v for c in ('\r', '\n', '\x00')):
            raise ValueError('User-Agent 过长或含非法字符')
        return v

    request_interval: float = Field(1.5, ge=0.3, le=30, title='115 API 请求间隔（秒）')
    retry_max: int = Field(5, ge=0, le=10, title='115 限速自动重试次数')
    retry_cooldown: int = Field(30, ge=5, le=600, title='限速等待基础时长（秒）')
    timeout: int = Field(30, ge=5, le=120, title='请求超时（秒）')
    page_size: int = Field(1000, ge=20, le=1150, title='每页条目数')
    max_entries: int = Field(0, ge=0, le=100000000, title='单次扫描最大条目数')
    allow_cloud_changes: bool = Field(False, title='允许修改网盘文件')

    @field_validator('cookie')
    @classmethod
    def validate_cookie(cls, v):
        if '\r' in v.get_secret_value() or '\n' in v.get_secret_value():
            raise ValueError('Cookie 不能包含换行')
        return v


class Mutation(BaseModel):
    action: str
    file_id: str = ''
    parent_id: str = '0'
    name: str = ''
    confirmed: bool = False

    @field_validator('action')
    @classmethod
    def action_ok(cls, v):
        if v not in ('mkdir', 'rename', 'move', 'copy', 'delete'):
            raise ValueError('不支持此操作')
        return v

    @field_validator('file_id', 'parent_id')
    @classmethod
    def ids(cls, v):
        if v and not re.fullmatch(r'\d{1,20}', v):
            raise ValueError('ID 必须为数字')
        return v

    @field_validator('name')
    @classmethod
    def name_ok(cls, v):
        if v and (v in ('.', '..') or any(c in v for c in ('/', '\\', '\x00'))):
            raise ValueError('名称不合规')
        return v


class LoginStart(BaseModel):
    device: str = 'wechatmini'

    @field_validator('device')
    @classmethod
    def device_ok(cls, v):
        if v in RETIRED_DEVICES:
            raise ValueError('115 已下架电脑客户端（' + RETIRED_DEVICES[v] + '），该类型的凭据不可用；请改选微信小程序、115管理 App 或 TV 等类型')
        if v not in DEVICES:
            raise ValueError('不支持的设备类型')
        return v


EDITABLE = {
    'cookie', 'request_interval', 'timeout', 'page_size', 'max_entries', 'allow_cloud_changes',
    'retry_max', 'retry_cooldown', 'cloud_cid', 'strm_directory', 'share_mappings',
    'share_receive_cid', 'share_cleanup_days', 'share_cleanup_hours', 'share_sync_interval_hours', 'share_sidecar_mode',
    'strm_link_format', 'strm_keep_suffix', 'strm_exist_policy', 'strm_conflict_policy',
    'video_suffixes', 'min_video_mb', 'sync_mode', 'scan_strategy', 'sync_cron', 'life_events',
    'life_interval', 'sidecar_sync', 'strm_cleanup', 'strm_base_url', 'mappings', 'api_user_agent',
    'play_mode', 'link_cache_minutes', 'prefetch_episodes',
}
HOT_EDITABLE = frozenset({
    'allow_cloud_changes', 'play_mode', 'prefetch_episodes', 'link_cache_minutes',
    'request_interval', 'retry_cooldown', 'retry_max', 'share_sidecar_mode',
})


def share_sync_enabled(cfg):
    return bool(cfg.share_sync_interval_hours and cfg.share_mappings and cfg.cookie.get_secret_value())


async def share_sync_if_due(cfg, life, store):
    if not share_sync_enabled(cfg) or life.lock.locked() or life.engine.lock.locked():
        return
    try:
        last = await store.get('share-last-auto-sync', default=None)
        now = int(time.time())
        if last is not None and now - last < cfg.share_sync_interval_hours * 3600:
            return
        if not share_sync_enabled(cfg) or life.lock.locked() or life.engine.lock.locked():
            return
        async with life.lock:
            await store_set_retry(store, 'share-last-auto-sync', now)
            result = await life.engine.run_share_sync(dry_run=False)
        await log_event(store, 'info', '分享同步', '分享定时同步完成：新增 %d，未变 %d' % (
            result['written'], result['unchanged']))
    except Exception:
        await log_event(store, 'warn', '分享同步', '分享定时同步未完成，请检查分享状态和登录状态')


class SharePreview(BaseModel):
    share_url: str = ''
    share_code: str = ''
    receive_code: str = ''
    share_cid: str = Field('0', pattern='^[0-9]{1,20}$')
    cid: str = Field('', pattern='^$|^[0-9]{1,20}$')

    @model_validator(mode='after')
    def normalize_fields(self):
        raw = (self.share_url or self.share_code or '').strip()
        if not raw:
            raise ValueError('请填写分享链接或分享码')
        self.share_url = raw
        if self.cid and 'share_cid' in self.model_fields_set and int(self.cid) != int(self.share_cid):
            raise ValueError('分享目录 CID 冲突')
        if self.cid:
            self.share_cid = self.cid
        return self


class ShareSync(BaseModel):
    name: str = ''
    dry_run: bool = False
    background: bool = False


class ShareCleanup(BaseModel):
    dry_run: bool = Field(True, strict=True)
    days: int | None = Field(None, ge=0, le=365, strict=True)
    hours: int | None = Field(None, ge=0, le=8760, strict=True)


class ConfigPayload(BaseModel):
    values: dict = Field(default_factory=dict)


class ResetPayload(BaseModel):
    fields: list[str] = Field(default_factory=list)


class PlayTestPayload(BaseModel):
    pickcode: str = Field(..., title='115 文件提取码', description='在「网盘文件」页点「诊断」自动带入')
    ua: str = Field('', title='播放器 User-Agent（可选）', description='填入播放器实际的 UA 可探测「按播放器 UA 签发+拉流」是否可用（302 的真实链路）；留空则探测通用组合')

    @field_validator('pickcode')
    @classmethod
    def pickcode_ok(cls, v):
        if not re.fullmatch('[a-zA-Z0-9]{6,40}', v):
            raise ValueError('提取码不合规')
        return v

    @field_validator('ua')
    @classmethod
    def ua_ok(cls, v):
        if '\r' in v or '\n' in v or len(v) > 300:
            raise ValueError('UA 不合规')
        return v


class RewritePayload(BaseModel):
    expected_target: str = ''
    old_base: str = Field('', title='旧地址（可选）', description='留空=替换所有旧地址；填写 http(s)://域名或IP[:端口] 时只替换来自该地址的 STRM')
    dry_run: bool = Field(True, title='预览模式', description='true=只统计可替换数量，不修改任何文件')

    @field_validator('old_base', 'expected_target')
    @classmethod
    def old_base_ok(cls, v):
        v = v.strip().rstrip('/')
        if v:
            p = urlsplit(v)
            if (p.scheme not in ('http', 'https') or not p.hostname or p.username is not None
                    or p.port == 0 or p.query or p.fragment or p.path not in ('', '/') or any(c.isspace() for c in v)):
                raise ValueError('旧地址格式：http(s)://域名或IP[:端口]')
            v = f'{p.scheme}://{p.netloc}'
        return v.lower()


class _CompatCtx:
    """Minimal proxy overriding entry_id for legacy play route compatibility while reusing ctx.effect."""

    def __init__(self, base_ctx, legacy_id: str):
        self._ctx = base_ctx
        self.entry_id = legacy_id

    @property
    def effect(self):
        return self._ctx.effect

    def __getattr__(self, name):
        return getattr(self._ctx, name)


def _spawn_task(ctx, coro, *, name: str):
    task_fn = getattr(ctx, 'task', None)
    if callable(task_fn):
        return task_fn(coro, name=name)
    return asyncio.ensure_future(coro)


async def setup_p115_strm(
    ctx,
    store,
    ops,
    files,
    routes,
    *,
    plugin_id: str = DEFAULT_PLUGIN_ID,
    legacy_compat_id: str = 'p115-library',
):
    """Initialize 115 STRM subsystem, background loops, admin routes under /p115, and play routes."""
    config_lock = asyncio.Lock()

    def serialized(fn):
        @wraps(fn)
        async def dispatch(*args, **kwargs):
            await boot_ready.wait()
            async with config_lock:
                return await fn(*args, **kwargs)
        return dispatch

    boot_ready = asyncio.Event()
    boot_task = rewrite_task = None
    stored, saved_cookie, saved_ua = await asyncio.gather(
        store.get('panel-settings', default={}), store.get('qr-cookie'), store.get('qr-ua', default=''))
    stored = stored or {}
    if isinstance(stored, dict) and stored.get('max_entries') in (100000, 1000000):
        stored['max_entries'] = 0
        await store.set('panel-settings', stored, secret=bool(stored.get('share_mappings')))

    raw_cfg = getattr(ctx, 'config', None)
    migrated = dict(raw_cfg) if isinstance(raw_cfg, dict) else {}
    try:
        cfg = Settings(**{**migrated, **stored})
    except ValidationError:
        cfg = Settings()


    if saved_cookie:
        cfg.cookie = SecretStr(saved_cookie)

    login = Login(cfg, store, plugin_id=plugin_id)
    drive = Drive(cfg, plugin_id=plugin_id)
    drive.ua = cfg.api_user_agent or saved_ua or 'Mozilla/5.0'
    life = LifeSTRM(cfg, drive, store, files, ops, routes, ctx, plugin_id=plugin_id)
    shares = SharePlayback(life.engine, cfg, store, drive)

    def library_cids():
        roots = {s['cloud_cid'] for s in mapping_specs(cfg.mappings)}
        if cfg.cloud_cid and cfg.strm_directory:
            roots.add(cfg.cloud_cid)
        return roots

    cleanup_task = None
    share_sync_task = None
    share_bg_task = None

    def cleanup_enabled():
        return bool(shares.effective_cleanup_hours() and cfg.share_receive_cid and cfg.cookie.get_secret_value())

    async def cleanup_loop():
        while cleanup_enabled():
            await shares.cleanup_if_due(library_cids())
            await asyncio.sleep(900)

    async def share_sync_loop():
        while share_sync_enabled(cfg):
            await share_sync_if_due(cfg, life, store)
            await asyncio.sleep(60)

    def start_share_tasks():
        nonlocal cleanup_task, share_sync_task
        if cleanup_enabled() and (cleanup_task is None or cleanup_task.done()):
            cleanup_task = _spawn_task(ctx, cleanup_loop(), name='115-share-cleanup')
        if share_sync_enabled(cfg) and (share_sync_task is None or share_sync_task.done()):
            share_sync_task = _spawn_task(ctx, share_sync_loop(), name='115-share-sync')

    async def stop_shares():
        tasks = [t for t in (cleanup_task, share_sync_task, share_bg_task) if t and not t.done()]
        if share_bg_task and not share_bg_task.done():
            life.engine.cancelled = True
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _close_http_pools():
        if boot_task and not boot_task.done():
            boot_task.cancel()
            await asyncio.gather(boot_task, return_exceptions=True)
        await cancel_rewrite()
        await stop_shares()
        await prefetcher.reset()
        tasks = [t for t in (life.run_task, life.task) if t and not t.done()]
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        for pool in (getattr(drive, '_http', None), getattr(life.engine, '_cdn', None)):
            if pool is not None and not pool.is_closed:
                try:
                    await pool.aclose()
                except Exception:
                    pass

    effect_fn = getattr(ctx, 'effect', None)
    if callable(effect_fn):
        effect_fn(_close_http_pools)

    async def prefetch_log(message):
        await log_event(store, 'info', '播放', message)

    prefetcher = Prefetcher(cfg, drive, life.engine, prefetch_log)
    async def boot():
        try:
            await life.boot()
            start_share_tasks()
            boot_ready.set()
            await log_event(store, 'info', '系统', '115 STRM 模块已启动（面板日志栏开始记录）')
        except Exception:
            life.state.update(state='failed', error='STRM 初始化失败')
        finally:
            boot_ready.set()

    op_prefix = f'plugins.{plugin_id}.p115'
    admin = APIRouter(prefix='/p115', route_class=SafeRoute)
    login_cache = {'at': 0., 'data': {}}
    play_log_at = {}
    play_stats = dict(total=0, direct_302=0, proxy=0, cache_hits=0, cache_misses=0,
                      errors=0, compat_hits=0, last_play_at=0, started_at=int(time.time()))

    async def proxy_stream(url, sign_ua, sign_headers, request, pickcode='', name='', *, rev, active_fid=''):
        require_session(rev)
        if active_fid:
            shares.begin_play(active_fid)
        client = httpx.AsyncClient(transport=http_transport(plugin_id), trust_env=False,
                                   timeout=httpx.Timeout(cfg.timeout, read=120.), follow_redirects=True)
        upstream = None
        handed_off = False
        released = False

        async def close():
            nonlocal released
            try:
                if upstream is not None:
                    await upstream.aclose()
            finally:
                try:
                    await client.aclose()
                finally:
                    if active_fid and not released:
                        released = True
                        shares.end_play(active_fid)

        class Relay(StreamingResponse):
            async def __call__(self, scope, receive, send):
                try:
                    await super().__call__(scope, receive, send)
                finally:
                    await close()

        try:
            for attempt in range(2):
                require_session(rev)
                headers = cdn_headers(url, sign_ua, sign_headers, cfg.cookie.get_secret_value())
                if request.headers.get('range'):
                    headers['Range'] = request.headers['range']
                upstream = await client.send(client.build_request(request.method, url, headers=headers), stream=True)
                require_session(rev)
                if attempt or not pickcode or upstream.status_code not in (401, 403, 410):
                    break
                await upstream.aclose()
                upstream = None
                drive.invalidate_links(pickcode)
                url, sign_ua, sign_headers = await drive.link_signed(pickcode, allow_cookie_url=True, fresh=True)
            relay = {key: upstream.headers[key] for key in ('content-type', 'content-length', 'content-range',
                     'accept-ranges', 'last-modified', 'etag', 'content-encoding') if key in upstream.headers}

            async def gen():
                if request.method != 'HEAD':
                    async for chunk in upstream.aiter_raw():
                        if rev != drive.session_rev:
                            return
                        yield chunk

            response = Relay(gen(), status_code=upstream.status_code, headers=relay)
            handed_off = True
            return response
        except HTTPException:
            raise
        except Exception:
            raise DriveError('115 直链连接失败，请稍后重试') from None
        finally:
            if not handed_off:
                await close()

    def visible_shares():
        return [dict(s, receive_code='****' if s['receive_code'] else '') for s in share_mapping_specs(cfg.share_mappings)]

    def is_busy():
        return bool(job['state'] == 'running' or life.lock.locked() or life.engine.lock.locked()
                    or (life.run_task is not None and not life.run_task.done())
                    or (share_bg_task is not None and not share_bg_task.done()))

    def check_idle():
        if is_busy():
            raise HTTPException(409, '同步或地址替换正在进行，请稍后再试')

    def require_session(rev=None):
        if not valid_cookie(cfg.cookie.get_secret_value()) or (rev is not None and rev != drive.session_rev):
            raise HTTPException(401, '请先登录 115')
        return drive.session_rev

    async def reset_session():
        drive.reset_session()
        login_cache.update(at=0., data=None)
        life.engine.__dict__.pop('_fallback', None)
        life._cid_scope_cache.clear()
        play_log_at.clear()
        await prefetcher.reset()

    async def apply_settings(patch, origin='保存'):
        unknown = set(patch) - EDITABLE
        if unknown:
            raise HTTPException(400, '不支持的配置项')
        candidate = {f: getattr(cfg, f) for f in EDITABLE}
        candidate.update(patch)
        if 'share_cleanup_hours' in patch and 'share_cleanup_days' not in patch:
            candidate['share_cleanup_days'] = 0
        elif 'share_cleanup_days' in patch and 'share_cleanup_hours' not in patch:
            raw_days = patch.get('share_cleanup_days')
            if isinstance(raw_days, int) and not isinstance(raw_days, bool) and raw_days >= 0:
                candidate['share_cleanup_hours'] = raw_days * 24
        cookie = patch.get('cookie')
        if 'cookie' in patch and (not isinstance(cookie, str) or (cookie and not valid_cookie(cookie))):
            raise HTTPException(400, '115 Cookie 格式不正确，请检查登录凭据')
        if 'share_mappings' in patch and isinstance(patch['share_mappings'], str) and '****' in patch['share_mappings']:
            passwords = {s['share_code']: s['receive_code'] for s in share_mapping_specs(cfg.share_mappings)}
            try:
                rows = json.loads(patch['share_mappings'])
                for row in rows:
                    if row.get('receive_code') == '****':
                        row['receive_code'] = passwords[row['share_code']]
                candidate['share_mappings'] = json.dumps(rows, ensure_ascii=False)
            except (ValueError, TypeError, AttributeError, KeyError):
                raise HTTPException(400, '请重新填写分享提取码') from None
        try:
            new = Settings(**candidate)
            if 'sync_cron' in patch:
                Cron(new.sync_cron).next_after(time.time())
        except ValidationError as e:
            detail = '；'.join('.'.join(str(x) for x in err['loc']) + '：' + err['msg'] for err in e.errors()[:3])
            raise HTTPException(400, '设置校验未通过：' + detail) from None
        except ValueError:
            raise HTTPException(400, 'cron 表达式没有可用的触发时间') from None
        changed = set()
        for f in EDITABLE:
            if f == 'cookie':
                if 'cookie' in patch and cookie != cfg.cookie.get_secret_value():
                    changed.add('cookie')
            elif getattr(new, f) != getattr(cfg, f):
                changed.add(f)
        hot_only = ('cookie' not in patch) and changed.issubset(HOT_EDITABLE)
        if not hot_only:
            check_idle()
        await store.set(
            'panel-settings',
            {f: getattr(new, f) for f in EDITABLE if f != 'cookie'},
            secret=bool(new.share_mappings),
        )
        if hot_only:
            for f in changed:
                setattr(cfg, f, getattr(new, f))
            await log_event(store, 'info', '配置', f'轻量配置已{origin}并热生效')
            return {'applied': True, 'hot': True}
        if 'cookie' in patch:
            if cookie:
                await store.set('qr-cookie', cookie, secret=True)
            else:
                await store.delete('qr-cookie')
            await store.delete('qr-ua')
            login.token = None
            login.svg = ''
        await stop_shares()
        for f in EDITABLE:
            setattr(cfg, f, getattr(new, f))
        if 'cookie' in patch:
            await reset_session()
        drive.ua = cfg.api_user_agent or await store.get('qr-ua', default='') or 'Mozilla/5.0'
        await life.restart()
        start_share_tasks()
        await log_event(store, 'info', '配置', f'配置已{origin}并生效')
        return {'applied': True, 'hot': False}

    @admin.post('/login/start', operation_id=f'{op_prefix}.login.start')
    @serialized
    async def login_start(body: LoginStart = LoginStart()):
        try:
            result = await login.start(body.device)
            await store.set('panel-device', body.device)
            return result
        except DriveError:
            raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None

    @admin.get('/login/qr', operation_id=f'{op_prefix}.login.qr')
    @serialized
    async def login_qr():
        return Response(login.svg, media_type='image/svg+xml', headers={'Cache-Control': 'no-store'})

    @admin.get('/login/info', operation_id=f'{op_prefix}.login.info', summary='当前登录账号与容量')
    @serialized
    async def login_info(refresh: bool = False):
        if not cfg.cookie.get_secret_value():
            return {'logged_in': False}
        now = time.monotonic()
        if refresh or not login_cache['data'] or now - login_cache['at'] > 600:
            try:
                login_cache['data'] = await drive.account()
                login_cache['at'] = now
            except DriveError:
                login_cache['data'] = {'error': '凭据验证失败'}
        return {'logged_in': True, **login_cache['data']}

    @admin.post('/login/poll', operation_id=f'{op_prefix}.login.poll')
    @serialized
    async def login_poll():
        try:
            check_idle()
            result = await login.poll()
            if result.get('state') == 'logged_in':
                await reset_session()
                await stop_shares()
                drive.ua = mint_ua(cfg)
                await life.restart()
                start_share_tasks()
                await log_event(store, 'info', '登录', '扫码登录成功')
                life.signal.set()
            return result
        except DriveError:
            await log_event(store, 'error', '登录', '扫码登录失败')
            raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None

    @admin.get('/strm/status', operation_id=f'{op_prefix}.strm.status')
    async def strm_status():
        await boot_ready.wait()
        has_cookie = bool(cfg.cookie.get_secret_value())
        mappings = life.engine.cfg.parsed_mappings if has_cookie else []
        state = dict(life.state)
        if state.get('state') == 'running':
            eng = life.engine.status
            state.update({k: eng.get(k, 0) for k in ('seen', 'written', 'unchanged', 'sidecars', 'deleted', 'conflicts', 'skipped')})
            running_at = eng.get('running_at')
            if running_at:
                state['running_for'] = int(time.time()) - int(running_at)
            until = eng.get('throttle_until') or 0
            if until:
                state['throttle_wait'] = max(0, int(until) - int(time.time()))
                state['throttle_count'] = eng.get('throttle_count', 0)
                state['throttle_limit'] = eng.get('throttle_limit', 0)
                state['throttle_reason'] = eng.get('throttle_reason', '')
        checkpoint_dirs = 0
        if has_cookie:
            for mapping in mappings:
                ck = await store.get('checkpoint:' + scope_key(mapping), default={})
                if isinstance(ck, dict):
                    if isinstance(ck.get('done'), dict):
                        checkpoint_dirs += len(ck['done'])
                    elif isinstance(ck.get('count'), int):
                        checkpoint_dirs += ck['count']
        return {
            **state,
            'directory': cfg.strm_directory,
            'enabled': bool(mappings),
            'mapping_count': len(mappings),
            'life_events': cfg.life_events,
            'cron': cfg.sync_cron,
            'sync_mode': cfg.sync_mode,
            'checkpoint_dirs': checkpoint_dirs,
            'mapping_specs': mapping_specs(cfg.mappings) if cfg.mappings else [],
        }

    @admin.post('/strm/reconcile', operation_id=f'{op_prefix}.strm.reconcile')
    async def strm_reconcile():
        await boot_ready.wait()
        check_idle()
        await life.after_upload()
        return {'requested': True}

    @admin.post('/strm/full', operation_id=f'{op_prefix}.strm.full', summary='开始全量同步')
    async def strm_full():
        await boot_ready.wait()
        check_idle()
        if config_lock.locked():
            raise HTTPException(409, '设置正在更新，请稍后')
        life.run_task = _spawn_task(ctx, life.tick(force=True, mode='full'), name='115-strm-full')
        return {'started': True, 'mode': 'full'}

    @admin.post('/strm/incremental', operation_id=f'{op_prefix}.strm.incremental', summary='开始增量同步')
    async def strm_incremental():
        await boot_ready.wait()
        check_idle()
        if config_lock.locked():
            raise HTTPException(409, '设置正在更新，请稍后')
        life.run_task = _spawn_task(ctx, life.tick(force=True, mode='incremental'), name='115-strm-incremental')
        return {'started': True, 'mode': 'incremental'}

    @admin.post('/strm/stop', operation_id=f'{op_prefix}.strm.stop', summary='停止当前同步（已写 STRM 与断点进度保留）')
    async def strm_stop():
        await boot_ready.wait()
        result = await life.stop()
        if result is None:
            return {'ok': False, 'message': '当前没有正在进行的同步'}
        if not result:
            return {'ok': True, 'message': '已发出停止指令，正在收尾（等待当前请求返回），几秒后状态会变为「已停止」'}
        return {'ok': True, 'message': '同步已停止，已写入的 STRM 保留'}

    @admin.post('/strm/clear-checkpoint', operation_id=f'{op_prefix}.strm.clear-checkpoint', summary='清除断点记录（下次全量从头完整扫描）')
    async def strm_clear_checkpoint():
        check_idle()
        try:
            mappings = life.engine.cfg.parsed_mappings
        except DriveError:
            raise HTTPException(400, '请检查登录凭据') from None
        cleared = 0
        for mapping in mappings:
            key = 'checkpoint:' + scope_key(mapping)
            root = await store.get(key, default=None)
            if root is None:
                continue
            nodes = (root.get('nodes') or []) if isinstance(root, dict) else []
            for nk in nodes:
                try:
                    await store.delete(nk)
                except Exception:
                    pass
            await store.delete(key)
            cleared += 1
        try:
            await log_event(store, 'info', '同步', '已清除 %d 个映射的断点记录，下次全量同步将从头完整扫描' % cleared)
        except Exception:
            pass
        return {'ok': True, 'cleared': cleared}

    @admin.post('/strm/rewrite', operation_id=f'{op_prefix}.strm.rewrite', summary='存量 STRM 地址替换（外网地址变更后无需重新同步）')
    async def strm_rewrite(body: RewritePayload):
        check_idle()
        if config_lock.locked():
            raise HTTPException(409, '设置正在更新，请稍后')
        async with life.lock:
            return await rewrite_locked(body)

    counters = ('scanned', 'rewritten', 'unchanged', 'modified', 'failed')
    job = dict(state='idle', dry_run=True, target='', total=0, elapsed=0, eta_seconds=None,
               error='', **dict.fromkeys(counters, 0))
    started = 0

    def progress(total, stats):
        job.update(total=total, **{key: stats[key] for key in counters})

    async def run_rewrite(body, target):
        try:
            async with life.lock:
                await life.engine.rewrite_origins(target, body.old_base, body.dry_run, progress=progress)
            job.update(state='completed')
        except asyncio.CancelledError:
            job.update(state='cancelled')
            raise
        except Exception:
            job.update(state='failed', error='地址替换失败，请检查目录与清单')
        finally:
            job.update(elapsed=int(time.monotonic() - started))

    @admin.post('/strm/rewrite/start', operation_id=f'{op_prefix}.strm.rewrite.start')
    async def start_rewrite(body: RewritePayload = RewritePayload()):
        nonlocal started, rewrite_task
        check_idle()
        if config_lock.locked() or (not body.dry_run and not body.expected_target):
            raise HTTPException(409, '请等待配置更新完成并确认目标地址')
        async with config_lock:
            target = await resolve_target(body)
            check_idle()
            started = time.monotonic()
            job.update(state='running', dry_run=body.dry_run, target=target, total=0, elapsed=0,
                       error='', **dict.fromkeys(counters, 0))
            rewrite_task = _spawn_task(ctx, run_rewrite(body, target), name='115-strm-rewrite')
            return dict(ok=True, state='running', dry_run=body.dry_run, target=target)

    @admin.get('/strm/rewrite/status', operation_id=f'{op_prefix}.strm.rewrite.status')
    async def rewrite_status():
        result = job.copy()
        if result['state'] == 'running':
            elapsed = time.monotonic() - started
            result['elapsed'] = int(elapsed)
            if result['scanned']:
                result['eta_seconds'] = int(elapsed * (result['total'] - result['scanned']) / result['scanned'])
        return result

    @admin.post('/strm/rewrite/cancel', operation_id=f'{op_prefix}.strm.rewrite.cancel')
    async def cancel_rewrite():
        task = rewrite_task
        if task and not task.done():
            if not task.cancelling():
                task.cancel()
            await asyncio.shield(asyncio.gather(task, return_exceptions=True))
            if task is rewrite_task and job['state'] == 'running':
                job.update(state='cancelled', elapsed=int(time.monotonic() - started))
        return dict(ok=True, state=job['state'])

    async def resolve_target(body):
        if not cfg.cookie.get_secret_value():
            raise HTTPException(400, '地址替换不访问 115，但同步记录按 115 账号区分，需先登录才能定位记录：请在面板「115账号」页扫码登录或粘贴 Cookie')
        if not life.engine.cfg.parsed_mappings:
            raise HTTPException(400, '请先配置同步映射（多目录映射或单目录 CID + STRM 目录）')
        if life.engine.lock.locked():
            raise HTTPException(409, '同步正在进行，请稍后再试')
        base_override = (getattr(cfg, 'strm_base_url', '') or '').strip()
        try:
            sample = await routes.sign(ctx, '/play/EXAMPLE', absolute=not base_override)
        except ValueError:
            raise HTTPException(
                400,
                'MovieClaw 未配置外部访问地址（设置 → 应用），无法确定替换目标地址。'
                '修复任选其一：① 在 MovieClaw「设置 → 应用」填写外部访问地址；'
                '② 在本插件「STRM配置 → strm直连地址」填写外网可达地址后再预览',
            ) from None
        except Exception:
            raise HTTPException(502, '无法获取当前签发地址，请稍后重试') from None
        sample = rebase_url(sample, base_override)
        u = urlsplit(sample)
        if u.scheme not in ('http', 'https') or not u.netloc or u.username is not None:
            raise HTTPException(502, '当前签发地址无效')
        target = (u.scheme + '://' + u.netloc).lower()
        if not body.dry_run and body.expected_target and target != body.expected_target:
            raise HTTPException(409, '目标地址已变更，请重新预览')
        return target

    async def rewrite_locked(body):
        target = await resolve_target(body)
        try:
            result = await life.engine.rewrite_origins(target, body.old_base, body.dry_run)
        except DriveError:
            raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None
        await log_event(
            store,
            'info',
            '同步',
            'STRM 地址替换'
            + ('（预览，未修改文件）' if body.dry_run else '完成')
            + '：目标 ' + target + '，'
            + ('可替换 ' if body.dry_run else '已替换 ') + str(result['rewritten'])
            + '，已最新 ' + str(result['unchanged']) + '，共 ' + str(result['scanned']) + ' 条记录'
            + (('（文件缺失 ' + str(result['missing']) + '，已修改跳过 ' + str(result['modified']) + '）')
               if result['missing'] or result['modified'] else ''),
        )
        return result

    @admin.get('/config', operation_id=f'{op_prefix}.config.show', summary='控制台可见的当前配置')
    @serialized
    async def config_show():
        values = {k: getattr(cfg, k) for k in sorted(EDITABLE) if k != 'cookie'}
        values['share_cleanup_hours'] = shares.effective_cleanup_hours()
        if cfg.share_mappings:
            values['share_mappings'] = json.dumps(visible_shares(), ensure_ascii=False)
        _base = (getattr(cfg, 'strm_base_url', '') or '').strip()
        try:
            sample = await routes.sign(ctx, '/play/EXAMPLE', absolute=not _base)
        except Exception:
            sample = f'/api/v1/plugins/{plugin_id}/play/EXAMPLE'
        sample = rebase_url(sample, _base)
        stored_device = await store.get('panel-device', default='wechatmini')
        device = stored_device if stored_device in DEVICES else 'wechatmini'
        if device != stored_device:
            await store.set('panel-device', device)
        return {
            'values': values,
            'secrets_set': ['cookie'] if cfg.cookie.get_secret_value() else [],
            'sample_play_url': sample,
            'devices': DEVICES,
            'device': device,
            'defaults': {'sync_cron': '*/20 8-23 * * *', 'video_suffixes': DEFAULT_SUFFIXES},
        }

    @admin.post('/config', operation_id=f'{op_prefix}.config.save', summary='保存配置（存入插件私有数据，立即生效，无需重启）')
    @serialized
    async def config_save(body: ConfigPayload):
        if not body.values:
            return {'applied': True}
        return await apply_settings(dict(body.values))

    @admin.post('/config/reset', operation_id=f'{op_prefix}.config.reset', summary='重置指定配置项为默认值（立即生效）')
    @serialized
    async def config_reset(body: ResetPayload):
        unknown = set(body.fields) - EDITABLE
        if unknown:
            raise HTTPException(400, '不支持的配置项')
        if not body.fields:
            return {'applied': True}
        defaults = Settings()
        patch = {}
        for name in body.fields:
            value = getattr(defaults, name)
            patch[name] = value.get_secret_value() if isinstance(value, SecretStr) else value
        return await apply_settings(patch)

    @admin.get('/login/diag', operation_id=f'{op_prefix}.login.diag', summary='诊断服务器到 115 扫码接口的连通性')
    async def login_diag():
        start = time.monotonic()
        results = {}
        async with httpx.AsyncClient(
            transport=http_transport(plugin_id),
            timeout=15,
            trust_env=False,
            follow_redirects=False,
        ) as c:
            try:
                r = await c.get('https://qrcodeapi.115.com/api/1.0/web/1.0/token/')
                try:
                    ok = bool(r.json().get('state')) if r.status_code == 200 else False
                except Exception:
                    ok = False
                results['token'] = (
                    {'ok': ok, 'http': r.status_code, 'detail': '连接正常' if ok else f'扫码接口响应异常（HTTP {r.status_code}）'}
                    if ok
                    else {'ok': False, 'http': r.status_code, 'detail': 'token 接口不可用（HTTP ' + str(r.status_code) + '）'}
                )
            except Exception:
                results['token'] = {'ok': False, 'detail': '连接失败：无法访问 qrcodeapi.115.com（超时/DNS/代理问题）'}
            try:
                r = await c.get('https://passportapi.115.com/app/1.0/web/1.0/check/sso')
                results['confirm'] = {
                    'ok': r.status_code in (200, 401, 403),
                    'http': r.status_code,
                    'detail': '连接正常' if r.status_code in (200, 401, 403) else f'确认接口返回 HTTP {r.status_code}',
                }
            except Exception:
                results['confirm'] = {'ok': False, 'detail': '连接失败：无法访问 passportapi.115.com（扫码确认走此域名，不通则无法换取 Cookie）'}
        if cfg.cookie.get_secret_value():
            try:
                await drive.request('GET', 'https://webapi.115.com/files/index_info')
                results['cookie'] = {'ok': True, 'detail': '当前 Cookie 有效（UA 一致，可直接使用）'}
            except DriveError:
                results['cookie'] = {'ok': False, 'detail': '当前 Cookie 被拒绝'}
        return {'ok': all(x['ok'] for x in results.values()), 'elapsed': round(time.monotonic() - start, 2), 'checks': results}

    @admin.get('/dirs', operation_id=f'{op_prefix}.dirs', summary='115 目录选择器数据')
    async def dirs(cid: str = '0'):
        if not re.fullmatch(r'\d{1,20}', cid):
            raise HTTPException(400, '目录 ID 不合规')
        try:
            return await drive.dirs(cid)
        except DriveError:
            raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None

    @admin.get('/sync/next-runs', operation_id=f'{op_prefix}.sync.next-runs', summary='cron 最近 5 次运行时间')
    async def sync_next_runs(expr: str = ''):
        expression = ' '.join((expr or cfg.sync_cron).split())
        try:
            cron = Cron(expression)
            runs = cron.next_runs(time.time(), 5)
        except ValueError as e:
            raise HTTPException(400, 'cron 表达式无效：' + str(e)) from None
        return {'runs': [datetime.fromtimestamp(t).strftime('%Y-%m-%d %H:%M:%S') for t in runs]}

    @admin.get('/sync/history', operation_id=f'{op_prefix}.sync.history', summary='最近 20 次同步运行记录')
    async def sync_history():
        rows = await store.get('sync-history', default=[]) or []
        return {'history': list(reversed(rows))}

    @admin.get('/log/list', operation_id=f'{op_prefix}.log.list', summary='运行日志：事件 + 同步历史')
    async def log_list():
        events = list(reversed(await store.get('runtime-log', default=[]) or []))
        history = list(reversed(await store.get('sync-history', default=[]) or []))
        return {'events': events, 'history': history}

    @admin.get('/config/export', operation_id=f'{op_prefix}.config.export', summary='导出配置备份（不含 Cookie）')
    @serialized
    async def config_export():
        values = {f: getattr(cfg, f) for f in sorted(EDITABLE) if f not in ('cookie', 'share_mappings')}
        body = json.dumps({'plugin': plugin_id, 'version': '2.8.3', 'values': values}, ensure_ascii=False, indent=2)
        return Response(
            body,
            media_type='application/json',
            headers={'Content-Disposition': f'attachment; filename="{plugin_id}-p115-config.json"'},
        )

    @admin.post('/config/import', operation_id=f'{op_prefix}.config.import', summary='导入配置备份（校验后立即生效，Cookie 不受影响）')
    @serialized
    async def config_import(body: ConfigPayload):
        values = {k: v for k, v in dict(body.values).items() if k != 'cookie'}
        if not values:
            raise HTTPException(400, '备份文件中没有可导入的配置')
        return await apply_settings(values, '导入')

    @admin.get('/status', operation_id=f'{op_prefix}.status', summary='同步状态')
    async def status():
        return {'configured': bool(cfg.cookie.get_secret_value()), 'allow_cloud_changes': cfg.allow_cloud_changes,
                'compat_mounted': compat_mounted, 'sync_busy': is_busy(), 'play_stats': dict(play_stats)}

    @admin.get('/browse', operation_id=f'{op_prefix}.browse', summary='浏览 115 目录')
    async def browse(cid: str = '0', offset: int = 0):
        if not re.fullmatch(r'\d{1,20}', cid) or offset < 0:
            raise HTTPException(400, '目录或分页不合规')
        try:
            return await drive.list(cid, offset)
        except DriveError:
            raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None

    @admin.get('/download/{pickcode}', operation_id=f'{op_prefix}.download', summary='115 文件下载直链')
    async def download(pickcode: str, request: Request):
        rev = require_session()
        try:
            if cfg.play_mode == 'proxy':
                url, sign_ua, sign_headers = await drive.link_signed(pickcode, allow_cookie_url=True)
                await log_event(store, 'info', '播放', '下载直链（中转）')
                return await proxy_stream(url, sign_ua, sign_headers, request, pickcode=pickcode, rev=rev)
            url, _, _ = await drive.link_signed(pickcode, ua=request.headers.get('user-agent', ''))
            await log_event(store, 'info', '播放', '下载直链（302）')
            require_session(rev)
            return RedirectResponse(url, status_code=302)
        except DriveError:
            await log_event(store, 'error', '播放', '下载直链签发失败')
            raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None

    @admin.post('/play/test', operation_id=f'{op_prefix}.play.test', summary='播放诊断：直链签发与 CDN 拉流探测')
    async def play_test(body: PlayTestPayload):
        rev = require_session()
        try:
            async with asyncio.timeout(20):
                return await diagnose_play(body, rev)
        except TimeoutError:
            raise HTTPException(504, '播放诊断超时，请稍后重试') from None

    async def diagnose_play(body, rev):
        report = {'sign': [], 'cdn': []}
        url = None
        sign_ua = ''
        sign_headers = {}
        probes = [
            ('m115·空 UA（p115client/115driver 默认）', 'm115', ''),
            ('m115·凭据 UA（当前登录 UA）', 'm115', drive.ua),
        ]
        if body.ua:
            probes = [
                ('m115·播放器 UA（302 真实链路，alist 模型）', 'm115', body.ua),
                ('RSA·播放器 UA', 'rsa', body.ua),
            ] + probes
        probes += [
            ('RSA·空 UA（p115client 老协议）', 'rsa', ''),
            ('RSA·凭据 UA', 'rsa', drive.ua),
        ]
        for label, proto, ua in probes:
            try:
                signer = drive.sign_m115 if proto == 'm115' else drive.sign_once
                require_session(rev)
                async with asyncio.timeout(5):
                    url, sign_ua, sign_headers = await signer(body.pickcode, ua=ua, allow_cookie_url=True)
                f = parse_qs(urlsplit(url).query).get('f', [''])[0]
                report['sign'].append({
                    'label': label,
                    'ok': True,
                    'f': f,
                    'host': urlsplit(url).hostname,
                    'url_header': sorted(sign_headers),
                })
                break
            except (DriveError, TimeoutError):
                report['sign'].append({'label': label, 'ok': False, 'error': '签发失败或超时'})

        if url:
            require_session(rev)
            async with httpx.AsyncClient(transport=http_transport(plugin_id), timeout=5.,
                                         trust_env=False, follow_redirects=False) as client:
                async def probe(label, headers):
                    require_session(rev)
                    status = 0
                    try:
                        async with asyncio.timeout(5):
                            client.cookies.clear()
                            async with client.stream('GET', url, headers={**headers, 'Range': 'bytes=0-1023'}) as response:
                                # A server may ignore Range and send an entire movie.
                                async for _ in response.aiter_raw(chunk_size=1024):
                                    break
                                status = response.status_code
                    except (httpx.HTTPError, TimeoutError):
                        pass
                    report['cdn'].append({'label': label, 'status': status, 'ok': status in (200, 206)})

                cookie = cfg.cookie.get_secret_value()
                await probe('服务器中转模拟', cdn_headers(url, sign_ua, sign_headers, cookie))
                uas = [('签发 UA', sign_ua), ('空 UA', ''), ('播放器 UA', body.ua), ('凭据 UA', drive.ua)]
                seen = set()
                for label, ua in uas:
                    if ua in seen:
                        continue
                    seen.add(ua)
                    await probe(label, cdn_headers(url, ua, {}))
                    if trusted_cdn(url):
                        await probe(label+'＋Cookie', cdn_headers(url, ua, {}, cookie))

        passed = sum(1 for c in report['cdn'] if c['ok'])
        ok_sign = next((s for s in report['sign'] if s['ok']), None)
        await log_event(
            store,
            'info' if url else 'error',
            '播放',
            '播放诊断：签发'
            + (('成功（' + ok_sign['label'] + '，f=' + ok_sign['f'] + '，' + str(ok_sign['host']) + '）') if url else '全部失败')
            + ((', 响应头字段：' + ','.join(ok_sign['url_header']) if ok_sign and ok_sign.get('url_header') else '') if url else '')
            + ('；CDN 探测 ' + str(passed) + '/' + str(len(report['cdn'])) + ' 项通过' if url else ''),
        )
        return report

    @admin.post('/files', operation_id=f'{op_prefix}.files', summary='修改 115 文件（需设置开启及明确确认）')
    async def mutate(body: Mutation):
        if not cfg.allow_cloud_changes or not body.confirmed:
            raise HTTPException(403, '网盘修改未开启或未确认')
        if body.action != 'mkdir' and not body.file_id:
            raise HTTPException(400, '缺少文件 ID')
        if body.action in ('mkdir', 'rename') and not body.name:
            raise HTTPException(400, '缺少名称')
        try:
            await drive.mutate(body.action, body.file_id, body.parent_id, body.name)
            return {'success': True}
        except DriveError:
            raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None

    @admin.post('/share/preview', operation_id=f'{op_prefix}.share.preview')
    async def share_preview(body: SharePreview):
        try:
            code, password = parse_share_url(body.share_url, body.receive_code if body.receive_code != '****' else '')
            if body.receive_code == '****':
                password = next((s['receive_code'] for s in share_mapping_specs(cfg.share_mappings) if s['share_code'] == code), '')
            page = await drive.share_snap(code, password, str(int(body.share_cid)), limit=50)
        except ValueError:
            raise HTTPException(400, '分享链接、提取码或目录 CID 不正确') from None
        except DriveError:
            raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None
        folders = [{'name': i['name'], 'cid': i['id']} for i in page['items'] if i['is_dir']]
        sample_files = len(page['items']) - len(folders)
        sample_folders = len(folders)
        return dict(
            title=page['title'],
            count=page['count'],
            total=page['count'],
            folders=folders,
            sample_files=sample_files,
            sample_folders=sample_folders,
            file_count=sample_files,
            dir_count=sample_folders,
        )

    async def _run_share_bg(dry_run: bool, target_name: str):
        try:
            async with life.lock:
                await life.engine.run_share_sync(dry_run, target_name)
        except asyncio.CancelledError:
            raise
        except DriveError:
            pass
        except Exception:
            if isinstance(life.engine.share_status, dict):
                life.engine.share_status.update(
                    state='failed', phase='failed', finished_at=int(time.time()),
                    error='分享同步失败，请检查目录授权、登录及外部访问地址',
                )

    @admin.post('/share/sync', operation_id=f'{op_prefix}.share.sync')
    async def share_sync(body: ShareSync = ShareSync()):
        nonlocal share_bg_task
        check_idle()
        if config_lock.locked():
            raise HTTPException(409, '设置正在更新，请稍后')
        if body.background:
            specs = [s for s in share_mapping_specs(cfg.share_mappings) if not body.name or s['name'] == body.name]
            if not specs:
                raise HTTPException(400, '请先配置要同步的分享映射')
            now_ts = int(time.time())
            life.engine.cancelled = False
            life.engine.share_status = {
                'state': 'running', 'phase': 'walking', 'dry_run': body.dry_run,
                'started_at': now_ts, 'finished_at': 0, 'elapsed_sec': 0, 'mappings': [],
                'queue_total': len(specs), 'queue_index': 1,
                'current_mapping': specs[0]['name'] or specs[0].get('strm_directory') or '',
                'dirs_done': 0, 'dirs_total': 1, 'walk_seen': 0, 'walk_videos': 0,
                'walk_sidecars': 0, 'write_done': 0, 'write_total': 0, 'current_path': '',
                'scan_triggered': 0, 'scan_failures': 0,
            }
            share_bg_task = _spawn_task(ctx, _run_share_bg(body.dry_run, body.name), name='115-share-sync-bg')
            return {
                'started': True,
                'state': 'running',
                'dry_run': body.dry_run,
                'name': body.name,
                'queue_total': len(specs),
            }
        async with life.lock:
            try:
                return await life.engine.run_share_sync(body.dry_run, body.name)
            except DriveError:
                raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None

    @admin.post('/share/stop', operation_id=f'{op_prefix}.share.stop', summary='停止正在进行的分享同步')
    async def share_stop():
        task = share_bg_task
        running_status = isinstance(life.engine.share_status, dict) and life.engine.share_status.get('state') == 'running'
        if not running_status and (task is None or task.done()):
            return {'ok': False, 'message': '当前没有正在进行的分享同步'}
        life.engine.cancelled = True
        if task and not task.done():
            if not task.cancelling():
                task.cancel()
            try:
                await asyncio.wait_for(asyncio.shield(asyncio.gather(task, return_exceptions=True)), timeout=5)
            except TimeoutError:
                return {'ok': True, 'message': '已发出停止指令，正在收尾（等待当前请求返回）', 'state': 'running'}
        if isinstance(life.engine.share_status, dict) and life.engine.share_status.get('state') == 'running':
            life.engine.share_status.update(state='cancelled', phase='cancelled', finished_at=int(time.time()))
        return {'ok': True, 'message': '分享同步已停止，已写入的 STRM 保留', 'state': (life.engine.share_status or {}).get('state', 'cancelled')}

    @admin.get('/share/status', operation_id=f'{op_prefix}.share.status')
    async def share_status():
        mappings = visible_shares()
        received = await shares.snapshot()
        cached = Counter()
        for fid, entry in received.items():
            scope = entry.get('scope')
            if not scope:
                record = await life.engine.play_index.get(fid)
                scope = (record or {}).get('scope')
            if scope:
                cached[scope] += 1
        for spec in mappings:
            sk = share_scope_key(spec)
            nodes = await life.engine.manifest_nodes('share-manifest:' + sk)
            videos = {
                path
                for node in nodes.values()
                for path, record in node.get('records', {}).items()
                if path.endswith('.strm') and record.get('fid')
            }
            spec.update(
                strm_count=len(videos),
                cached_count=cached['share:' + sk],
                last_sync=await store.get('share-last-sync:' + sk, default={}),
            )
        last_sync = dict(life.engine.share_status or await store.get('share-sync-status', default={}) or {})
        if last_sync.get('state') == 'running' and last_sync.get('started_at'):
            last_sync['running_for'] = max(0, int(time.time()) - int(last_sync['started_at']))
        return dict(
            mappings=mappings,
            received_count=len(received),
            last_auto_sync=await store.get('share-last-auto-sync', default=0),
            share_sync_interval_hours=cfg.share_sync_interval_hours,
            last_sync=last_sync,
        )

    @admin.post('/share/cleanup', operation_id=f'{op_prefix}.share.cleanup')
    async def share_cleanup(body: ShareCleanup = ShareCleanup()):
        if body.hours is not None:
            hours = body.hours
        elif body.days is not None:
            hours = body.days * 24
        else:
            hours = shares.effective_cleanup_hours()
        try:
            return await shares.cleanup(dry_run=body.dry_run, library_cids=library_cids(), hours=hours)
        except DriveError:
            raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None

    if routes is not None:
        routes.mount(ctx, admin)

    public = APIRouter(route_class=SafeRoute)

    @public.get(
        '/play/{fid}',
        name='play',
        operation_id=f'plugins.{plugin_id}.play',
        summary='验签后换取 115 直链播放',
    )
    async def public_play(fid: str, request: Request):
        return await play(fid, request)

    @public.head('/play/{fid}', operation_id=f'plugins.{plugin_id}.play_head', include_in_schema=False)
    async def public_play_head(fid: str, request: Request):
        return await play(fid, request)

    async def play(fid: str, request: Request, *, _compat=False):
        # Keep the route identity internal, never a caller-controlled query field.
        play_stats['total'] += 1
        play_stats['last_play_at'] = int(time.time())
        if _compat:
            play_stats['compat_hits'] += 1
        try:
            response = await serve_play(fid, request)
        except Exception:
            play_stats['errors'] += 1
            raise
        if response.status_code >= 400:
            play_stats['errors'] += 1
        else:
            play_stats['direct_302' if isinstance(response, RedirectResponse) else 'proxy'] += 1
        return response

    async def serve_play(fid: str, request: Request):
        rev = require_session()
        record = await life.engine.play_index.get(fid) if re.fullmatch(r'[0-9a-f]{24}', fid) else None
        if not record and re.fullmatch(r'[0-9a-f]{24}', fid) and cfg.cookie.get_secret_value():
            record = await life.engine.play_fallback(fid)
        require_session(rev)
        if not record:
            raise HTTPException(404, '文件不存在')
        name = str(record.get('name') or fid)
        pickcode = str(record.get('pickcode') or '')
        now = time.monotonic()
        try:
            if cfg.play_mode == 'proxy':
                pickcode, (url, sign_ua, sign_headers) = await shares.sign(fid, record, allow_cookie_url=True)
                info = drive.last_sign
                play_stats['cache_hits' if info.get('cached') else 'cache_misses'] += 1
                if not info.get('cached'):
                    await log_event(store, 'info', '播放', '中转播放（' + info['proto'] + ' 签发 ' + '%.1fs' % info['elapsed'] + '）')
                require_session(rev)
                if record.get('source') != 'share':
                    prefetcher.schedule(fid, '', True)
                return await proxy_stream(
                    url, sign_ua, sign_headers, request, pickcode=pickcode, name=name, rev=rev,
                    active_fid=fid if record.get('source') == 'share' else '',
                )

            pickcode, (url, _, _) = await shares.sign(fid, record, ua=request.headers.get('user-agent', ''))
            info = drive.last_sign
            play_stats['cache_hits' if info.get('cached') else 'cache_misses'] += 1
            if not info.get('cached'):
                await log_event(
                    store,
                    'info',
                    '播放',
                    '302 直连（' + info['proto'] + ' 签发 ' + '%.1fs' % info['elapsed'] + '）',
                )
            elif now - play_log_at.get(fid, 0.) > 60.:
                play_log_at[fid] = now
                await log_event(store, 'info', '播放', '302 直连（复用缓存直链）')
            require_session(rev)
            if record.get('source') != 'share':
                prefetcher.schedule(fid, request.headers.get('user-agent', ''), False)
            return RedirectResponse(url, status_code=302)
        except DriveError:
            if record.get('source') == 'share':
                raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None
            await log_event(store, 'error', '播放', 'STRM 播放失败，请检查登录和网络')
            raise HTTPException(502, '115 操作失败，请检查登录、目录与网络') from None

    if routes is not None:
        routes.mount(ctx, public, zone='public')

    compat_public = None
    compat_mounted = False
    if legacy_compat_id and legacy_compat_id != plugin_id:
        compat_public = APIRouter(route_class=SafeRoute)

        @compat_public.get(
            '/play/{fid}',
            operation_id=f'plugins.{legacy_compat_id}.play',
            summary='兼容旧版 p115-library STRM 验签播放',
        )
        async def compat_play(fid: str, request: Request):
            return await play(fid, request, _compat=True)

        @compat_public.head('/play/{fid}', operation_id=f'plugins.{legacy_compat_id}.play_head', include_in_schema=False)
        async def compat_play_head(fid: str, request: Request):
            return await play(fid, request, _compat=True)

        if routes is not None:
            try:
                routes.mount(_CompatCtx(ctx, legacy_compat_id), compat_public, zone='public')
                compat_mounted = True
            except Exception as exc:
                _log = getattr(ctx, 'logger', None) or logging.getLogger(__name__)
                _log.warning('旧版兼容播放路由 (%s) 跳过挂载（可能原插件仍在运行）', legacy_compat_id)

    boot_task = _spawn_task(ctx, boot(), name='115-strm-boot')
    return {
        'play_stats': play_stats,
        'boot_task': boot_task,
        'boot_ready': boot_ready,
        'cfg': cfg,
        'drive': drive,
        'login': login,
        'life': life,
        'shares': shares,
        'prefetcher': prefetcher,
        'admin_router': admin,
        'public_router': public,
        'compat_router': compat_public,
        'compat_mounted': compat_mounted,
    }
