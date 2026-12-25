"""RE0 OpenAPI. The unlock POST is never replayed, including on OAuth expiry."""
import hashlib
import re
import secrets
import time
from datetime import datetime, timedelta, timezone
from urllib.parse import urlencode, urlsplit

from . import BaseProvider, ProviderError, ResourceHit, endpoint
from .proxy_auth import DEFAULT_PROXY_BASE, ProxyClient, new_proxy_user_key

CALLBACK = '/api/v1/plugins/yunpan-sub/providers/re0/oauth/callback'
MP_ENDPOINT = 'https://re0.me/api/open'
PROBE = '/resources/movie/550'
KEY_CHECKIN = 're0_checkin_v1'
SLUG = re.compile(r'[A-Za-z0-9_-]{1,128}')


def slug_of(value):
    value = value.strip()
    if SLUG.fullmatch(value):
        return value
    parsed = urlsplit(value)
    if parsed.hostname in ('re0.me', 'hdhive.com', 'www.re0.me', 'www.hdhive.com'):
        slug = parsed.path.rstrip('/').split('/')[-1]
        if SLUG.fullmatch(slug):
            return slug
    return ''


def price(row):
    # An explicit user price is authoritative even when a generic free flag is stale.
    n = row.get('actual_unlock_points')
    if n is None:
        if any(row.get(k) is True for k in ('is_unlocked', 'is_free_for_user', 'is_free')):
            return 0
        n = row.get('unlock_points', row.get('points'))
    if re.fullmatch('[0-9]{1,9}', str(n)):
        return int(n)
    return None


def day():
    return datetime.now(timezone(timedelta(hours=8))).date().isoformat()


async def budget(store):
    record = await store.get('re0_budget', default={}) or {}
    today = day()
    return record if record.get('day') == today else {'day': today, 'used': 0}


def mp_fields(raw):
    """Extract a single same-object pair. Never combine unrelated accounts."""
    pairs, partial = [], set()
    cookies = False
    stack = [raw]
    while stack:
        node = stack.pop()
        if isinstance(node, list):
            stack.extend(node)
        if not isinstance(node, dict):
            continue
        stack.extend(v for v in node.values() if isinstance(v, (dict, list)))
        cookies |= any("cookie" in k.lower() and bool(v) for k, v in node.items())
        values = [node.get(k) for k in ("hdhive_api_key", "hdhive_access_token")]
        if any(isinstance(v, str) and "*" in v for v in values):
            raise ProviderError("字段含 * 脱敏，需使用原始 OpenAPI 凭据")
        if all(values):
            pairs.append(node)
        elif any(values):
            partial.add("Access Token" if values[0] else "OpenAPI Secret")
    if len(pairs) == 1:
        return pairs[0]
    if len(pairs) > 1 or len(partial) > 1:
        raise ProviderError("请仅选择同一账号的一组影巢配置")
    if partial:
        raise ProviderError("缺少 " + partial.pop())
    if cookies:
        raise ProviderError("仅检测到 Cookie 会话，请提供 OpenAPI Secret 和 Access Token")
    raise ProviderError("未找到影巢 OpenAPI Secret 和 Access Token")


def _as_tag_list(val) -> list:
    if isinstance(val, (list, tuple, set)):
        return [str(x or '').strip() for x in val if str(x or '').strip()]
    if isinstance(val, str) and val.strip():
        return [val.strip()]
    return []


_RE0_DATE_NOISE_RE = re.compile(r'(?<!\d)(?:19|20)\d{2}[-/.年]\d{1,2}(?:[-/.月]\d{1,2}日?)?')


def _format_re0_title(row: dict) -> str:
    """Enrich bare RE0 title with structured resolution/source/subtitle/remark metadata."""
    base = str(row.get('title') or row.get('name') or row.get('resource_name') or row.get('description') or '').strip()
    tags = []
    seen = set()
    base_low = base.lower()
    for field in ('video_resolution', 'resolution', 'source', 'subtitle_language', 'subtitle_type'):
        for item in _as_tag_list(row.get(field)):
            low = item.lower()
            if low in seen or (base_low and low in base_low):
                continue
            seen.add(low)
            tags.append(item)
    size_txt = str(row.get('share_size') or '').strip()
    if size_txt and size_txt.lower() not in base_low and size_txt.lower() not in seen:
        tags.append(size_txt)
        seen.add(size_txt.lower())
    remark = str(row.get('remark') or '').strip()
    if remark:
        remark = _RE0_DATE_NOISE_RE.sub('', remark)
        remark = re.sub(r'\s+', ' ', remark).strip(' ·-_|，,。.')
        if len(remark) > 160:
            remark = remark[:160].rstrip()
        if remark.lower() in base_low:
            remark = ''
    if not tags and not remark:
        return base
    parts = [p for p in (base, ' '.join(tags), remark) if p]
    return ' '.join(parts)


class Re0(BaseProvider):
    @property
    def mp(self):
        return self.cfg.re0_auth_mode == 'mp'

    @property
    def proxy(self):
        return self.cfg.re0_auth_mode == 'proxy'

    @property
    def proxy_base(self):
        return (self.cfg.re0_proxy_base or DEFAULT_PROXY_BASE).rstrip('/')

    async def proxy_bundle(self):
        bundle = await self.read('proxy', {}) or {}
        return bundle if isinstance(bundle, dict) else {}

    def _proxy_client(self, user_key):
        cache_key = (self.proxy_base, self.cfg.re0_proxy_secret, user_key)
        cached = getattr(self, '_cached_proxy_client', None)
        if cached is not None and getattr(self, '_cached_proxy_key', None) == cache_key:
            return cached
        cli = ProxyClient(self.client, self.proxy_base, self.cfg.re0_proxy_secret, user_key)
        self._cached_proxy_client = cli
        self._cached_proxy_key = cache_key
        return cli

    async def proxy_request(self, path, body=None):
        bundle = await self.proxy_bundle()
        if not bundle.get('userid') or not bundle.get('proxy_user_key'):
            raise ProviderError('请先一键授权影巢')
        return await self._proxy_client(bundle['proxy_user_key']).request(
            'POST' if body is not None else 'GET', path, body=body)

    @staticmethod
    def _find_userid(data):
        if isinstance(data, dict):
            for key in ('userid', 'user_id', 'userId', 'id'):
                v = data.get(key)
                if isinstance(v, (str, int)) and str(v).isdigit():
                    return str(v)
            for v in data.values():
                found = Re0._find_userid(v)
                if found:
                    return found
        return ''

    async def check_profile(self):
        current = await self.engine.get_settings()
        if (current.re0_profile != self.cfg.re0_profile or current.re0_base_url != self.cfg.re0_base_url
                or current.re0_client_id != self.cfg.re0_client_id
                or current.re0_proxy_base != self.cfg.re0_proxy_base):
            raise ProviderError('授权配置已变化，请刷新后重试')
        return current

    @staticmethod
    def validate_probe(data):
        if isinstance(data, dict):
            data = data.get('resources', data.get('items', data.get('list')))
        if not isinstance(data, list):
            raise ProviderError('影巢未返回有效的资源列表，请核对授权')

    async def read_only(self, path):
        # Health and preview must never rotate or persist credentials.
        if self.proxy:
            bundle = await self.proxy_bundle()
            if not bundle.get('userid'):
                raise ProviderError('请先一键授权影巢')
            return await self.proxy_request(f"/api/v1/open/{bundle['userid']}/resources/movie/550")
        token = (await self.read('mp', {})).get('access_token') if self.mp else await self.read('access_token')
        if not token:
            raise ProviderError('请重新授权 RE0')
        return await self._request(path, token=token)

    async def probe(self):
        self.validate_probe(await self.read_only(PROBE))

    async def proxy_account_status(self, *, force: bool = False):
        """Read-only, redacted account summary for proxy mode (5-min memory cache, never exposes credentials)."""
        if not self.proxy:
            return {'available': False, 'mode': self.cfg.re0_auth_mode}
        bundle = await self.proxy_bundle()
        if not bundle.get('userid') or not bundle.get('proxy_user_key'):
            return {'available': False, 'mode': 'proxy', 'authorized': False}
        cache = getattr(self.engine, '_re0_account_cache', None)
        cache_key = (self.cfg.re0_profile, self.proxy_base, str(bundle['userid']), str(bundle.get('refresh_expires_at') or ''))
        now = time.time()
        if not force and isinstance(cache, tuple) and len(cache) == 3 and cache[1] == cache_key and (now - cache[0]) < 300:
            return dict(cache[2])
        me = await self.proxy_request(f"/api/v1/open/{bundle['userid']}/me")
        if not isinstance(me, dict):
            raise ProviderError('影巢账号状态读取异常')
        days_left = None
        exp = str(bundle.get('refresh_expires_at') or '')
        if exp:
            try:
                dt = datetime.fromisoformat(exp.replace('Z', '+00:00'))
                days_left = max(0, int((dt - datetime.now(timezone.utc)).total_seconds() // 86400))
            except Exception:
                days_left = None
        summary = {
            'available': True,
            'mode': 'proxy',
            'authorized': True,
            'points': int(me['points']) if isinstance(me.get('points'), (int, float)) else None,
            'level': me.get('level'),
            'checked_in_today': bool(me.get('checked_in_today')) if me.get('checked_in_today') is not None else None,
            'is_blocked': bool(me.get('is_blocked')),
            'days_left': days_left,
            'cached_at': int(now),
        }
        self.engine._re0_account_cache = (now, cache_key, summary)
        return dict(summary)

    async def checkin_state(self):
        rec = await self.store.get(KEY_CHECKIN, default={}) or {}
        if not isinstance(rec, dict):
            return {}
        today = day()
        return {
            'day': str(rec.get('day') or ''),
            'checked_today': rec.get('day') == today and bool(rec.get('checked_in')),
            'gained_points': int(rec.get('gained_points') or 0) if rec.get('day') == today else 0,
            'at': int(rec.get('at') or 0),
        }

    async def checkin(self, *, manual: bool = False):
        """Sign in to HDHive via authorized proxy or OpenAPI endpoint (never exposes credentials)."""
        today = day()
        now = int(time.time())
        async with self.engine.checkin_lock:
            await self.check_profile()
            saved = await self.store.get(KEY_CHECKIN, default={}) or {}
            if not isinstance(saved, dict):
                saved = {}
            if not manual and saved.get('day') == today and saved.get('checked_in'):
                return {
                    'ok': True,
                    'checked_in': False,
                    'already_checked_in': True,
                    'points': int(saved.get('gained_points') or 0),
                    'day': today,
                    'message': '今日已签到，明天再来',
                }
            if self.proxy:
                bundle = await self.proxy_bundle()
                if not bundle.get('userid') or not bundle.get('proxy_user_key'):
                    raise ProviderError('请先一键授权影巢')
                data = await self.proxy_request(f"/api/v1/open/{bundle['userid']}/checkin", {})
            else:
                token = await self.token()
                try:
                    data = await self._request('/checkin', {}, token=token)
                except ProviderError as exc:
                    if str(exc) != 'HTTP 401':
                        raise
                    data = await self._request('/checkin', {}, token=await self.token(token))

            if (not isinstance(data, dict) or data.get('success') is False or data.get('error')
                    or not isinstance(data.get('checked_in'), bool)):
                raise ProviderError('影巢签到返回异常，请稍后重试')
            checked_now = data['checked_in']
            raw_pts = data.get('points', 0)
            if isinstance(raw_pts, bool):
                pts = 0
            else:
                try:
                    pts = max(0, int(raw_pts or 0))
                except (TypeError, ValueError):
                    pts = 0
            async with self.engine.auth_lock:
                await self.check_profile()
                cur = await self.store.get(KEY_CHECKIN, default={}) or {}
                if not isinstance(cur, dict):
                    cur = {}
                prev_pts = int(cur.get('gained_points') or 0) if cur.get('day') == today else 0
                gained = pts if checked_now else prev_pts
                await self.store.set(KEY_CHECKIN, {
                    'day': today,
                    'checked_in': True,
                    'gained_points': gained,
                    'at': now,
                    'last_error_at': 0,
                }, secret=False)
                self.engine._re0_account_cache = None

        msg = (
            f'影巢签到成功，获得 {pts} 积分' if (checked_now and pts > 0)
            else ('影巢签到成功' if checked_now else '今日已签到，明天再来')
        )
        return {
            'ok': True,
            'checked_in': checked_now,
            'already_checked_in': not checked_now,
            'points': pts,
            'day': today,
            'message': msg,
        }

    async def maybe_auto_checkin(self):
        """Run daily automatic check-in at most once per Beijing day after configured hour."""
        if not self.cfg.re0_auto_checkin:
            return None
        now_dt = datetime.now(timezone(timedelta(hours=8)))
        if now_dt.hour < int(self.cfg.re0_checkin_hour or 0):
            return None
        today = now_dt.date().isoformat()
        saved = await self.store.get(KEY_CHECKIN, default={}) or {}
        if isinstance(saved, dict):
            if saved.get('day') == today and saved.get('checked_in'):
                return None
            # Cooldown 2 hours after a failed attempt so polling never hammers upstream.
            if (time.time() - float(saved.get('last_error_at') or 0)) < 7200:
                return None
        if self.proxy:
            bundle = await self.proxy_bundle()
            if not bundle.get('userid') or not bundle.get('proxy_user_key'):
                return None
        elif self.mp:
            mp_bundle = await self.read('mp', {}) or {}
            if not isinstance(mp_bundle, dict) or not mp_bundle.get('app_secret') or not mp_bundle.get('access_token'):
                return None
        else:
            if not await self.read('app_secret') or not await self.read('access_token'):
                return None
        try:
            res = await self.checkin(manual=False)
        except Exception:
            async with self.engine.auth_lock:
                profile_ok = True
                try:
                    await self.check_profile()
                except Exception:
                    profile_ok = False
                if profile_ok:
                    cur = await self.store.get(KEY_CHECKIN, default={}) or {}
                    if not isinstance(cur, dict):
                        cur = {}
                    if not (cur.get('day') == today and cur.get('checked_in')):
                        await self.store.set(KEY_CHECKIN, {
                            'day': str(cur.get('day') or ''),
                            'checked_in': bool(cur.get('checked_in')),
                            'gained_points': int(cur.get('gained_points') or 0),
                            'at': int(cur.get('at') or 0),
                            'last_error_at': int(time.time()),
                        }, secret=False)
            raise
        if res.get('checked_in'):
            await self.engine.activity.record('re0_checkin', level='info')
        return res

    async def select_profile(self, data):
        action = data.get('action')
        if action not in ('import', 'mp', 'oauth', 'proxy', 'forget'):
            raise ProviderError('无效授权操作')
        async with self.engine.unlock_lock, self.engine.auth_lock:
            self.engine._re0_account_cache = None
            cfg = await self.check_profile()
            if action == 'forget' and not self.mp and not self.proxy:
                await self.save('mp', {})
                return
            if action == 'proxy':
                await self.save('proxy', {})
                cfg.re0_unlock_mode = 'free_only'
                cfg.re0_profile = secrets.token_hex(16)
                cfg.re0_auth_mode = 'proxy'
                await self.save('oauth', {})
                await self.store.set(KEY_CHECKIN, {}, secret=False)
                await self.store.set('settings_v1', cfg.model_dump(), secret=True)
                return
            if action in ('import', 'mp'):
                bundle = await self.read('mp', {})
                if action == 'import':
                    data = mp_fields(data)
                    bundle = {}
                    for field, key in [('hdhive_api_key', 'app_secret'), ('hdhive_access_token', 'access_token'),
                                       ('hdhive_refresh_token', 'refresh_token')]:
                        value = data.get(field, '')
                        if key == 'refresh_token' and not value:
                            continue
                        if (not isinstance(value, str) or not re.fullmatch(r'[!-~]{1,8192}', value)
                                or '*' in value):
                            raise ProviderError('请提供未脱敏的影巢应用 Secret 和 Access Token')
                        bundle[key] = value
                if not bundle:
                    raise ProviderError('请先导入 MoviePilot 配置')
                # Never use an endpoint from the export or a custom OAuth application.
                result = await self._send(MP_ENDPOINT, PROBE, None, bundle['app_secret'], bundle['access_token'])
                self.validate_probe(result)
            # Reset paid consent before replacing the identity. Pending records and
            # the daily budget deliberately span all profiles.
            cfg.re0_unlock_mode = 'free_only'
            cfg.re0_profile = secrets.token_hex(16)
            cfg.re0_auth_mode = 'mp' if action in ('import', 'mp', 'forget') else 'oauth'
            await self.save('oauth', {})
            await self.store.set(KEY_CHECKIN, {}, secret=False)
            await self.store.set('settings_v1', cfg.model_dump(), secret=True)
            if action in ('import', 'forget'):
                await self.save('mp', bundle if action == 'import' else {})
                if action == 'forget' and self.proxy:
                    await self.save('proxy', {})

    @property
    def store(self):
        return self.engine.store

    @property
    def origin(self):
        return 'https://' + urlsplit(self.base).netloc

    @property
    def base(self):
        return MP_ENDPOINT if self.mp else endpoint(self.cfg.re0_base_url)

    async def save(self, key, value):
        await self.store.set('re0_' + key, value, secret=True)

    async def read(self, key, default=''):
        return await self.store.get('re0_' + key, default=default)

    async def _request(self, path, body=None, token=''):
        secret = (await self.read('mp', {})).get('app_secret') if self.mp else await self.read('app_secret')
        await self.check_profile()
        base = self.origin if path.startswith('/api/public/') else self.base
        return await self._send(base, path, body, secret, token)

    async def _send(self, base, path, body, secret, token):
        if not secret:
            raise ProviderError('请配置 RE0 应用 Secret')
        headers = {'X-API-Key': secret}
        if token:
            headers['Authorization'] = 'Bearer ' + token
        r = await self.client.request('POST' if body is not None else 'GET', base + path, headers=headers, json=body)
        payload = r.json()
        if isinstance(payload, dict):
            if payload.get('code') == 'OPENAPI_REFRESH_REQUIRED':
                raise ProviderError('HTTP 401')
            if payload.get('success') is False or payload.get('error'):
                raise ProviderError('RE0 拒绝请求，请核对权限和配额')
            return payload.get('data', payload)
        return payload

    async def start(self, callback, return_path='/'):
        if self.proxy:
            return await self._proxy_start(callback, return_path)
        if self.mp:
            raise ProviderError('请先切换至自建 OAuth 应用')
        if not self.cfg.re0_client_id or not await self.read('app_secret'):
            raise ProviderError('请先保存 Client ID 和应用 Secret')
        p = urlsplit(callback)
        if (p.scheme not in ('https', 'http') or not p.hostname or p.path != CALLBACK or p.query or p.fragment
                or p.username is not None or p.password is not None or '\\' in callback):
            raise ProviderError('回调地址不正确')
        if not re.fullmatch(r'/(?!/)[A-Za-z0-9._~/-]*', return_path):
            raise ProviderError('返回地址必须是本地插件路径')
        state = secrets.token_urlsafe(32)
        async with self.engine.auth_lock:
            await self.check_profile()
            await self.save('oauth', dict(state=state, uri=callback, return_path=return_path, deadline=time.time() + 600))
        return self.origin + '/openapi/authorize?' + urlencode(dict(client_id=self.cfg.re0_client_id,
            redirect_uri=callback, scope='query unlock', response_mode='redirect', state=state))

    async def _proxy_start(self, callback, return_path='/'):
        p = urlsplit(callback)
        if (p.scheme not in ('https', 'http') or not p.hostname or p.path != CALLBACK or p.query or p.fragment
                or p.username is not None or p.password is not None or '\\' in callback):
            raise ProviderError('回调地址不正确')
        if not re.fullmatch(r'/(?!/)[A-Za-z0-9._~/-]*', return_path):
            raise ProviderError('返回地址必须是本地插件路径')
        async with self.engine.auth_lock:
            await self.check_profile()
            bundle = await self.proxy_bundle()
            user_key = bundle.get('proxy_user_key') or new_proxy_user_key()
            state = secrets.token_urlsafe(32)
            await self.save('oauth', dict(state=state, uri=callback, return_path=return_path,
                                          deadline=time.time() + 600, proxy=True, proxy_user_key=user_key))
        data = await self._proxy_client(user_key).request(
            'POST', '/api/v1/oauth/start', params={'callback': callback})
        url = str((data or {}).get('authorize_url') or (data or {}).get('url') or '')
        if not url.startswith('https://'):
            raise ProviderError('影巢代理未返回有效的授权地址')
        return url

    async def _proxy_callback(self, pending, code, params):
        # The proxy issues / binds the authoritative proxy_user_key in callback query params;
        # fall back to pending only for state+code exchange flows.
        cb_key = str(params.get('proxy_user_key') or '').strip()
        if cb_key and not re.fullmatch(r'[A-Za-z0-9._~-]{8,128}', cb_key):
            raise ProviderError('影巢代理凭证校验失败，请重新一键授权')
        user_key = cb_key or pending.get('proxy_user_key') or ''
        userid = self._find_userid(params)
        data = None
        if not userid and code:
            try:
                data = await self._proxy_client(user_key).request(
                    'POST', '/api/v1/oauth/token', body={'code': code, 'redirect_uri': pending.get('uri', '')})
                userid = self._find_userid(data)
                if isinstance(data, dict) and data.get('proxy_user_key'):
                    user_key = str(data['proxy_user_key']).strip()
            except Exception:
                data = None
        if not userid or not user_key:
            raise ProviderError('授权完成但未识别影巢账号，请重试一键授权')
        if cb_key:
            try:
                me = await self._proxy_client(user_key).request('GET', f'/api/v1/open/{userid}/me')
            except Exception:
                raise ProviderError('影巢代理凭证校验失败，请重新一键授权') from None
            me_uid = self._find_userid(me)
            if not me_uid or me_uid != userid:
                raise ProviderError('影巢代理凭证校验失败，请重新一键授权')
            if isinstance(me, dict):
                data = me
        bundle = dict(proxy_user_key=user_key, userid=userid)
        for src in (params, data):
            if isinstance(src, dict):
                for key in ('refresh_expires_at', 'expires_at', 'username', 'nickname', 'display_name'):
                    if src.get(key):
                        bundle[key] = str(src[key])
        await self.save('proxy', bundle)
        await self.store.set(KEY_CHECKIN, {}, secret=False)
        self.engine._re0_account_cache = None
        return True

    async def stop(self):
        async with self.engine.unlock_lock, self.engine.auth_lock:
            await self.check_profile()
            if self.mp:
                raise ProviderError('请使用移除 MP 授权')
            self.engine._re0_account_cache = None
            await self.store.set(KEY_CHECKIN, {}, secret=False)
            if self.proxy:
                await self.save('proxy', {})
                await self.save('oauth', {})
                return
            await self.save('oauth', {})
            await self.save('access_token', '')
            await self.save('refresh_token', '')
            await self.save('expires', 0)

    async def callback(self, state, code='', error='', params=None):
        async with self.engine.auth_lock:
            await self.check_profile()
            if self.mp:
                raise ProviderError('自建授权已停用')
            pending = await self.read('oauth', {})
            params = params or {}
            proxy_cb = bool(isinstance(pending, dict) and pending.get('proxy')
                            and params.get('proxy_user_key') and self._find_userid(params))
            if not isinstance(pending, dict) or not pending or pending.get('deadline', 0) < time.time() or (
                    not proxy_cb and (not state or not secrets.compare_digest(
                        state.encode(), str(pending.get('state') or '').encode()))):
                raise ProviderError('授权状态无效或已过期')
            path = pending.get('return_path', '/')
            if pending.get('proxy'):
                if error:
                    await self.save('oauth', {})
                    return path, False
                await self._proxy_callback(pending, code, params or dict(state=state))
                await self.save('oauth', {})
                return path, True
            await self.save('oauth', {})
            if error or not code:
                return path, False
            data = await self._request('/api/public/openapi/oauth/token', dict(grant_type='authorization_code',
                                       redirect_uri=pending['uri'], code=code))
            await self._tokens(data, '')
            await self.store.set(KEY_CHECKIN, {}, secret=False)
            return path, True

    async def _tokens(self, data, refresh):
        if not data.get('access_token'):
            raise ProviderError('授权失败')
        ttl = int(data.get('expires_in') or 0)
        if self.mp:
            bundle = await self.read('mp', {})
            bundle.update(refresh_token=data.get('refresh_token') or refresh, access_token=data['access_token'],
                          expires=time.time() + ttl if ttl else 0)
            await self.save('mp', bundle)
            return
        await self.save('refresh_token', data.get('refresh_token') or refresh)
        await self.save('access_token', data['access_token'])
        await self.save('expires', time.time() + ttl if ttl else 0)

    async def token(self, rejected=None):
        if self.proxy:
            return 'proxy'
        async with self.engine.auth_lock:
            await self.check_profile()
            bundle = await self.read('mp', {}) if self.mp else {}
            current = bundle.get('access_token') if self.mp else await self.read('access_token')
            expires = bundle.get('expires') if self.mp else await self.read('expires', 0)
            if current and current != rejected and (not expires or expires > time.time() + 60):
                return current
            refresh = bundle.get('refresh_token') if self.mp else await self.read('refresh_token')
            if not refresh:
                raise ProviderError('请重新授权 RE0')
            data = await self._request('/api/public/openapi/oauth/refresh', {'refresh_token': refresh})
            await self._tokens(data, refresh)
            return data['access_token']

    async def get(self, path):
        if self.proxy:
            bundle = await self.proxy_bundle()
            if not bundle.get('userid'):
                raise ProviderError('请先一键授权影巢')
            return await self.proxy_request(f"/api/v1/open/{bundle['userid']}" + path)
        token = await self.token()
        try:
            return await self._request(path, token=token)
        except ProviderError as exc:
            if str(exc) != 'HTTP 401':
                raise
        return await self._request(path, token=await self.token(token))

    @staticmethod
    def key(slug):
        return 'share_' + hashlib.sha256(slug.encode()).hexdigest()

    @staticmethod
    def link(hit, row):
        password = next((str(row.get(k)).strip() for k in ('password', 'receive_code', 'access_code', 'pwd')
                         if re.fullmatch('[a-zA-Z0-9]{4}', str(row.get(k) or '').strip())), '')
        for key in ('full_url', 'url', 'share_link'):
            hit.url = str(row.get(key) or '').strip()
            hit.password = password
            if hit.normalize():
                return True
        hit.url = hit.password = ''
        return False

    async def search(self, query):
        if self.proxy:
            bundle = await self.proxy_bundle()
            if not bundle.get('userid'):
                raise ProviderError('请先一键授权影巢')
            rows = await self.proxy_request(f"/api/v1/open/{bundle['userid']}/resources/" + self.media(query))
        else:
            fetch = self.read_only if query.get('readonly') else self.get
            rows = await fetch('/resources/' + self.media(query))
        if isinstance(rows, dict):
            rows = rows.get('resources', rows.get('items', rows.get('list', [])))
        results = []
        for row in rows or []:
            if str(row.get('pan_type')) != '115':
                continue
            if str(row.get('validate_status') or '').strip().lower() == 'invalid':
                continue
            slug = slug_of(str(row.get('slug') or row.get('share_url') or row.get('url') or ''))
            title = _format_re0_title(row)
            hit = ResourceHit('115', '', title=title, slug=slug, points=price(row))
            saved = await self.read(self.key(slug), {}) if slug else {}
            if saved.get('pending') and saved.get('points') != 0:
                hit.fee = 'pending'
            elif saved and self.link(hit, saved):
                hit.fee, hit.points = 'unlocked', 0
            elif saved.get('quote_until', 0) > time.time():
                hit.fee, hit.points = 'locked', saved['points']
            elif hit.points == 0:
                hit.fee = 'unlocked' if row.get('is_unlocked') is True else 'free'
                self.link(hit, row)
            elif slug:
                hit.fee = 'locked' if hit.points else 'unknown'
            if slug or hit.url:
                results.append(hit)
        return results

    async def resolve(self, hit):
        if hit.url:
            return hit
        return await self.unlock(hit, 'free_only')

    async def clear_pending(self, slug):
        # Never remove a completed link. A manual reset does not refund today's reservation.
        async with self.engine.unlock_lock:
            key = self.key(slug)
            saved = await self.read(key, {})
            if not saved.get('pending') or saved.get('slug') != slug:
                raise ProviderError('没有对应的待核对记录')
            await self.save(key, {})

    async def _adjust_budget(self, record, cost, data):
        # Accounting metadata is advisory. Invalid values must not erase a valid link.
        for src in (data, data.get('unlock')):
            if not isinstance(src, dict):
                continue
            for key in ('cost_points', 'spent_points', 'actual_unlock_points', 'points_cost', 'actual_points', 'actual'):
                actual = src.get(key)
                if actual is None:
                    continue
                if re.fullmatch('[0-9]{1,9}', str(actual)):
                    await self.save('budget', dict(record, used=record['used'] + int(actual) - cost))
                return

    async def unlock(self, hit, mode):
        if not SLUG.fullmatch(hit.slug):
            raise ProviderError('无效资源编号')
        async with self.engine.unlock_lock:
            cfg = await self.check_profile()
            if 're0' not in cfg.enabled_providers or cfg.re0_base_url != self.cfg.re0_base_url:
                raise ProviderError('RE0 配置已变化，请重新搜索')
            key = self.key(hit.slug)
            saved = await self.read(key, {})
            if saved.get('pending') and saved.get('points') != 0:
                raise ProviderError('解锁结果待核对，禁止重复提交')
            if saved and self.link(hit, saved):
                hit.fee = 'unlocked'
                return hit
            if self.proxy:
                try:
                    detail = await self.proxy_request(f"/api/v1/open/{(await self.proxy_bundle())['userid']}/shares/" + hit.slug)
                except ProviderError:
                    detail = await self.proxy_request(f"/api/v1/open/{(await self.proxy_bundle())['userid']}/resources/" + hit.slug)
            else:
                detail = await self.get('/shares/' + hit.slug)
            if str(detail.get('pan_type', '115')) != '115' or detail.get('slug', hit.slug) != hit.slug:
                raise ProviderError('资源不匹配')
            cost = price(detail)
            if cost and mode == 'free_only':
                # Never turn a free lookup into user consent. Future searches can display
                # the corrected price; any paid attempt must still recheck it.
                hit.fee, hit.points, hit.url, hit.password = 'locked', cost, '', ''
                await self.save(key, dict(points=cost, quote_until=int(time.time()) + 1800))
                return hit
            if cost is None or (cost and (cost != hit.points or mode != cfg.re0_unlock_mode)):
                raise ProviderError('费用不明、已变更或解锁模式不允许')
            data = None
            if cost or not self.link(hit, detail):
                token = await self.token()
                record = await budget(self.store)
                if cost > cfg.re0_max_points_per_unlock or (cost and record['used'] + cost > cfg.re0_daily_points_budget):
                    raise ProviderError('超过单次或每日积分预算')
                if cost:
                    record['used'] += cost
                    await self.save('budget', record)
                    await self.save(key, dict(pending=True, slug=hit.slug, day=record['day'], points=cost))
                try:
                    if self.proxy:
                        data = await self.proxy_request(
                            f"/api/v1/open/{(await self.proxy_bundle())['userid']}/resources/unlock",
                            {'slug': hit.slug})
                    else:
                        data = await self._request('/resources/unlock', {'slug': hit.slug}, token)
                    if not self.link(hit, data):
                        raise ProviderError('未取得链接')
                except Exception:
                    if cost:
                        raise ProviderError('解锁结果待核对，禁止重复提交') from None
                    raise ProviderError('免费取链失败，请稍后再试') from None
            await self.save(key, dict(slug=hit.slug, url=hit.url, password=hit.password))
            hit.fee = 'unlocked' if cost or detail.get('is_unlocked') else 'free'
            hit.points = 0
            if data is not None:
                try:
                    await self._adjust_budget(record, cost, data)
                except Exception:
                    self.engine.log.warning('RE0 已保存链接，积分调整失败，保留预占记录')
            return hit
