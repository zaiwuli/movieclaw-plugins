"""Shared provider contract, per-site throttling and resource aggregation."""
import asyncio
import ssl
import re
import time
from dataclasses import dataclass, field
from email.utils import parsedate_to_datetime
from urllib.parse import urljoin, urlsplit

import httpx
from .circuit import Circuit, current_attempt
from cd2_client import CD2Error
from yunpan_sources import ProviderError, Candidate, RE_115_SHARE, parse_115_share_code, search_pansou, title_matches_resource

NAMES = ('pansou', 'tg', 're0', 'nullbr')
SOURCE_TIMEOUTS = {'nullbr': 8, 're0': 10, 'pansou': 12, 'tg': 20}
SECRETS = ('re0_app_secret', 're0_access_token', 're0_refresh_token', 'nullbr_api_key')


# Keep public guidance local. Transport exceptions, including provider wrappers,
# can contain credentials and must never be reflected as arbitrary strings.
_PUBLIC_ERRORS = frozenset({
    '连接或读取超时，请稍后重试', '网络连接失败，请检查地址与代理', 'TLS 握手失败，请检查证书和系统时间',
    '站点退避中，请稍后再试', '片源熔断冷却中，请稍后重试', '未配置 PanSou', '请先选择 TMDB 影片或剧集',
    '缺少 Nullbr 凭据', 'Nullbr 返回格式或授权异常', 'TG 代理配置无效，请检查代理地址与协议',
    'TG 频道未公开或用户名无效，请核对公开频道用户名', 'TG 代理连通失败，请检查 TG 代理地址是否可达',
    'TG 直连连通失败，国内网络请在设置中填写 TG 独立代理', '拒绝非公开频道跳转', '频道跳转次数超限',
    '请重新授权 RE0', '授权配置已变化，请刷新后重试', '影巢未返回有效的资源列表，请核对授权',
    '请先一键授权影巢', '授权状态无效或已过期', '授权完成但未识别影巢账号，请重试一键授权',
    '影巢代理会话建立失败，请稍后重试', '影巢代理请求失败，请稍后重试',
    '影巢代理未返回有效的授权地址', '影巢代理凭证校验失败，请重新一键授权', '自建授权已停用',
    '缺少 MC 订阅宿主权限，请重新批准插件权限', '存在遗留暂缓订阅，请点击安全恢复',
    '影巢账号状态读取异常', '影巢签到返回异常，请稍后重试',
    '字段含 * 脱敏，需使用原始 OpenAPI 凭据', '请仅选择同一账号的一组影巢配置',
    '缺少 Access Token', '缺少 OpenAPI Secret', '仅检测到 Cookie 会话，请提供 OpenAPI Secret 和 Access Token',
    '未找到影巢 OpenAPI Secret 和 Access Token', '请提供未脱敏的影巢应用 Secret 和 Access Token',
    '请先导入 MoviePilot 配置', '请配置 RE0 应用 Secret', 'RE0 拒绝请求，请核对权限和配额',
    '请先切换至自建 OAuth 应用', '请先保存 Client ID 和应用 Secret', '回调地址不正确',
    '返回地址必须是本地插件路径', '请使用移除 MP 授权', '没有对应的待核对记录', '无效授权操作',
    '无效资源编号', 'RE0 配置已变化，请重新搜索', '解锁结果待核对，禁止重复提交', '资源不匹配',
    '费用不明、已变更或解锁模式不允许', '超过单次或每日积分预算', '免费取链失败，请稍后再试',
    'CD2 未登录或系统未就绪', '115 会话失效，请重新扫码', '手选媒体库暂不可用，请刷新或改选媒体库',
    'CD2 连接或读取超时，请检查服务状态', 'CD2 连接参数无效，请检查地址与 API Token 格式',
    'CD2 TLS 握手失败，请检查证书与系统时间', 'CD2 连接失败，请检查服务地址与网络',
    '请先在设置中配置 CloudDrive2 地址与 API Token', '暂存目录与目标库不在同一个 CD2 挂载根下，拒绝跨云移动',
    'MovieClaw 中未找到可用的媒体库', '媒体库未绑定 115 网盘目录或根路径，请检查媒体库设置',
    '115 转存失败，请检查会话与分享状态', 'CD2 的 /115open 不支持直接转存分享链接，请在「设置」填写可选 115 Cookie，或在 CD2 中改用普通 /115 挂载',
})


def safe_error(exc):
    if isinstance(exc, CD2Error):
        message = str(exc)
        http = re.match(r'CD2 HTTP ([0-9]{3})\b', message)
        grpc = re.search(r'\bstatus=([0-9]{1,2})\b', message)
        if http or grpc:
            code = int(http[1]) if http else {16: 401, 7: 403, 8: 429}.get(int(grpc[1]))
            if code == 401:
                return 'CD2 授权已失效，请检查 API Token'
            if code == 403:
                return 'CD2 权限不足'
            if code == 429:
                return 'CD2 请求受限，请稍后重试'
            status = f'HTTP {code}' if http else f'gRPC status={grpc[1]}'
            return f'CD2 请求失败（{status}），请检查服务和挂载状态'
        return message if message in _PUBLIC_ERRORS else 'CD2 操作失败，请检查服务和目录权限'
    if isinstance(exc, (TimeoutError, httpx.TimeoutException)):
        return '连接或读取超时，请稍后重试'
    if isinstance(exc, ssl.SSLError) or (isinstance(exc, httpx.TransportError) and
            any(k in str(exc).lower() for k in ('ssl', 'tls', 'certificate'))):
        return 'TLS 握手失败，请检查证书和系统时间'
    if isinstance(exc, httpx.TransportError):
        return '网络连接失败，请检查地址与代理'
    if isinstance(exc, httpx.HTTPStatusError):
        exc = ProviderError(f'HTTP {exc.response.status_code}')
    if isinstance(exc, ProviderError):
        detail = str(exc)
        if detail in _PUBLIC_ERRORS:
            return detail
        if not re.fullmatch(r'HTTP [0-9]{3}', detail):
            return '来源请求失败，请检查配置和连接'
        return {'HTTP 401': 'HTTP 401 授权已失效', 'HTTP 403': 'HTTP 403 权限不足',
                'HTTP 408': 'HTTP 408 请求超时', 'HTTP 429': 'HTTP 429 站点限流，请稍后再试'}.get(detail, detail + ' 来源请求失败')
    return '数据源请求或解析失败'


def endpoint(raw):
    p = urlsplit(raw)
    if p.scheme != 'https' or not p.hostname or p.username is not None or p.password is not None or p.query or p.fragment or '\\' in raw:
        raise ProviderError('需要无凭据、无查询串的 HTTPS 地址')
    return raw.rstrip('/')


class Site:
    def __init__(self):
        self.lock = asyncio.Lock()
        self.next_at = self.blocked = self.failures = 0

    def backoff(self, header=''):
        self.failures += 1
        delay = min(300, 5 * 2 ** min(6, self.failures - 1))
        try:
            delay = max(delay, int(header) if header.isdigit() else parsedate_to_datetime(header).timestamp() - time.time())
        except (TypeError, ValueError, OverflowError):
            pass
        self.blocked = time.monotonic() + min(3600, delay)


class Client:
    def __init__(self, engine, http, cfg):
        self.sites, self.http, self.interval = engine.sites, http, cfg.provider_min_interval

    async def request(self, method, url, **kw):
        public_tg = method == 'GET' and url.startswith('https://t.me/s/') and kw.pop('follow_redirects', False)
        site = self.sites.setdefault(urlsplit(url).hostname, Site())
        async with site.lock:
            attempt = current_attempt.get()
            if attempt:
                attempt.check()
            if site.blocked > time.monotonic():
                raise ProviderError('站点退避中，请稍后再试')
            await asyncio.sleep(max(0, site.next_at - time.monotonic()))
            if attempt:
                attempt.check()
            site.next_at = time.monotonic() + self.interval
            kw.setdefault('timeout', 20)
            kw['follow_redirects'] = False
            try:
                if public_tg:
                    resp = await self._public_tg(url, kw)
                else:
                    resp = await self.http.request(method, url, **kw)
            except httpx.TransportError as exc:
                if attempt:
                    attempt.exception(exc)
                else:
                    site.backoff()
                raise ProviderError(safe_error(exc)) from None
            if attempt:
                attempt.status(resp.status_code, resp.headers.get('Retry-After'))
            if resp.status_code == 403 or (not attempt and (resp.status_code in (408, 429) or resp.status_code >= 500)):
                site.backoff(resp.headers.get('Retry-After', ''))
            if not resp.is_success:
                raise ProviderError(f'HTTP {resp.status_code}')
            site.failures = 0
            return resp

    async def _public_tg(self, url, kw):
        # Build each request without shared cookies, authorization or default headers.
        agent = kw.get('headers', {}).get('User-Agent', 'Mozilla/5.0')
        site = self.sites['t.me']
        for hop in range(3):
            target = urlsplit(url)
            if (target.scheme != 'https' or target.netloc.lower() not in ('t.me', 't.me:443')
                    or not re.fullmatch(r'/(?:s/)?[A-Za-z0-9_]+/?', target.path)):
                raise ProviderError('拒绝非公开频道跳转')
            if hop:
                await asyncio.sleep(max(0, site.next_at - time.monotonic()))
                site.next_at = time.monotonic() + self.interval
            req = httpx.Request('GET', url, headers={'User-Agent': agent})
            resp = await self.http.send(req, auth=None, follow_redirects=False)
            if not resp.has_redirect_location:
                return resp
            url = urljoin(url, resp.headers['location'])
        raise ProviderError('频道跳转次数超限')

    async def post(self, url, **kw):
        return await self.request('POST', url, **kw)

    async def get(self, url, **kw):
        return await self.request('GET', url, **kw)


@dataclass
class ResourceHit(Candidate):
    sources: list = field(default_factory=list)
    slug: str = ''
    points: int | None = 0
    fee: str = 'free'
    channel: str = ''
    from_live: bool = True

    def normalize(self):
        self.url = str(self.url or '').strip()
        self.password = str(self.password or '').strip()
        self.link_type = str(self.link_type or '').lower()
        if self.link_type == '115':
            self.url = re.sub(r'(?<=\w)/(?=[?#]|$)', '', self.url, count=1)
            if not RE_115_SHARE.fullmatch(self.url):
                return None
            code, pwd = parse_115_share_code(self.url)
            if not re.fullmatch('[a-zA-Z0-9]{4}', self.password or ''):
                self.password = pwd
            self.url = self.url.split('?')[0].split('#')[0]
            return code
        if self.link_type in ('magnet', 'ed2k') and self.url.lower().startswith(self.link_type + ':'):
            self.url = self.link_type + self.url[len(self.link_type):]
            return self.url


class BaseProvider:
    def __init__(self, engine, http, cfg):
        self.engine, self.cfg = engine, cfg
        self.client = Client(engine, http, cfg)
        self.errors = []
        self.partial_hits = []

    async def search(self, query):
        raise NotImplementedError

    async def resolve(self, hit):
        return hit

    @staticmethod
    def media(query):
        kind, mid = query.get('kind'), query.get('tmdb_id')
        if kind not in ('movie', 'tv') or type(mid) is not int or mid <= 0:
            raise ProviderError('请先选择 TMDB 影片或剧集')
        return f'{kind}/{mid}'


class PanSou(BaseProvider):
    async def search(self, query):
        s = self.cfg
        if not s.pansou_url:
            raise ProviderError('未配置 PanSou')
        rows = await search_pansou(self.client, s.pansou_url, query['q'], username=s.pansou_username,
                                   password=s.pansou_password, src=s.pansou_src, plugins=s.pansou_plugins,
                                   channels=s.pansou_channels or query.get('channels') or None)
        return [ResourceHit(**vars(c)) for c in rows]


class Telegram(BaseProvider):
    async def search(self, query):
        s, engine = self.cfg, self.engine
        channels = query.get('channels') or s.tg_channels
        if not channels:
            return []
        allowed = {x.lower() for x in channels}
        automatic = 'keywords' in query
        readonly = query.get('readonly', False)
        attempt = current_attempt.get()
        probing = attempt and attempt.circuit.probing
        expected_titles = list(query.get('keywords') or ([query['q']] if query.get('q') else []))
        for extra_k in ('original_title', 'english_title'):
            ev = str(query.get(extra_k) or '').strip()
            if ev and ev not in expected_titles:
                expected_titles.append(ev)
        if automatic and not probing:
            rows = await engine._load_all_tg_cache(readonly=readonly)
            if not rows and not readonly:
                await engine.sync_tg_channels(settings=s)
                rows = await engine._load_all_tg_cache()
            rows = [r for r in rows if (not query.get('channels') or r.get('channel','').lower() in allowed) and
                    title_matches_resource(r.get('title',''), expected_titles)]
        else:
            rows = []
        if not rows:
            for live in ([True] if probing or automatic or query.get('live') else [False, True]):
                result = await engine.list_tg_cache(query=query['q'], limit=query.get('limit', 20), live=live, channels=channels, readonly=readonly)
                self.errors = [e.get('error','TG 请求失败') for e in result.get('live_errors', [])]
                rows = [
                    r for r in result['items']
                    if (not automatic or r.get('channel', '').lower() in allowed)
                    and (not automatic or not expected_titles or title_matches_resource(r.get('title', ''), expected_titles))
                ]
                if rows:
                    break
        return [ResourceHit(r.get('link_type','115'), r.get('url') or '', r.get('password',''), r.get('title',''),
                            channel=r.get('channel',''), published_at=r.get('published_at',''),
                            from_live=bool(r.get('from_live'))) for r in rows if r.get('url')]


def matches_season(values, season):
    if not values or not season:
        return True
    if not isinstance(values, (list, tuple)):
        values = re.split(r'[,，;、]', str(values))
    for value in values:
        match = re.fullmatch(r'(?:[Ss]|第)?\s*(\d{1,4})\s*季?', str(value).strip())
        if match and int(match[1]) == int(season):
            return True
    return False


class Nullbr(BaseProvider):
    async def search(self, query):
        path = self.media(query)
        s = self.cfg
        key = await self.engine.store.get('nullbr_api_key', default='')
        if not key or not s.nullbr_app_id:
            raise ProviderError('缺少 Nullbr 凭据')
        self.partial_hits = []
        hits = self.partial_hits
        for page in range(1, 1 + (1 if query.get('test') else s.nullbr_max_pages)):
            try:
                resp = await self.client.get(f'{endpoint(s.nullbr_base_url)}/{path}/115', params={'page': page}, timeout=5.0,
                                             headers={'X-APP-ID': s.nullbr_app_id, 'X-API-KEY': key})
                body = resp.json()
                data = body.get('data', body)
                if '115' not in data:
                    raise ProviderError('Nullbr 返回格式或授权异常')
                rows = data['115'] or []
                for r in rows:
                    if not matches_season(r.get('season_list'), query.get('season')):
                        continue
                    hit = ResourceHit('115', str(r.get('share_link') or '').strip(),
                                      str(r.get('password') or r.get('access_code') or '').strip(),
                                      str(r.get('title') or '').strip())
                    if hit.normalize():
                        hits.append(hit)
                if not rows or page >= int(data.get('total_page') or data.get('total_pages') or data.get('pages') or 1):
                    break
            except Exception as exc:
                if not hits:
                    raise
                self.errors.append(safe_error(exc))
                break
        return hits


async def aggregate(engine, http, cfg, query):
    from .re0 import Re0
    providers = dict(pansou=PanSou, tg=Telegram, re0=Re0, nullbr=Nullbr)
    order = list(dict.fromkeys([*cfg.provider_order, *NAMES]))
    enabled = [n for n in order if n in cfg.enabled_providers and n in (query.get('providers') or NAMES)]
    counts, errors, merged = {}, {}, {}

    async def fetch(name):
        p = providers[name](engine, http, cfg)
        results = []
        try:
            try:
                async with engine.circuits[name].search(query.get('readonly', False)):
                    async with asyncio.timeout(SOURCE_TIMEOUTS[name]):
                        hits = await p.search(query)
            except TimeoutError as exc:
                p.errors.append(safe_error(exc))
                hits = p.partial_hits
            for h in hits:
                try:
                    # Discovery never resolves a slug. The transfer or explicit action owns that decision.
                    key = 're0:' + h.slug if not h.url and h.slug else h.normalize()
                    if key:
                        h.source, h.sources = name, [name]
                        results.append((key, h))
                except Exception as exc:
                    p.errors.append(safe_error(exc))
        except Exception as exc:
            p.errors.append(safe_error(exc))
        if p.errors:
            errors[name] = p.errors[0]
        return results

    for name, rows in zip(enabled, await asyncio.gather(*(fetch(n) for n in enabled))):
        counts[name] = len(rows)
        for key, h in rows:
            existing = merged.setdefault(key, h)
            if name not in existing.sources:
                existing.sources.append(name)
            existing.password = existing.password or h.password
            existing.title = existing.title or h.title
            if h.fee == 'unlocked':
                existing.fee = h.fee
    return list(merged.values()), counts, errors
