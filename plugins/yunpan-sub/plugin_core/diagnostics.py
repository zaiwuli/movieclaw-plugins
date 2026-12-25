"""Read-only connectivity checks and safe subscription diagnostics."""
import asyncio
import time
from providers import Client, ProviderError, Nullbr, safe_error
from providers.re0 import Re0
from yunpan_sources import test_tg_proxy_latency


class DiagnosticsMixin:
    async def health_matrix(self):
        cfg = await self.get_settings()
        mp = await self.store.get("re0_mp", default={}) or {}
        proxy_bundle = await self.store.get("re0_proxy", default={}) or {}
        re0_ready = (
            bool(proxy_bundle.get("userid") and proxy_bundle.get("proxy_user_key"))
            if cfg.re0_auth_mode == "proxy"
            else (
                bool(mp.get("app_secret") and mp.get("access_token"))
                if cfg.re0_auth_mode == "mp"
                else bool(await self.store.get("re0_app_secret", default="") and await self.store.get("re0_access_token", default=""))
            )
        )
        configured = dict(cd2=cfg.cd2_endpoint and cfg.cd2_token, cookie_115=cfg.cookie_115,
            pansou=cfg.pansou_url, tg=cfg.tg_channels,
            re0=re0_ready,
            nullbr=cfg.nullbr_app_id and await self.store.get("nullbr_api_key", default=""),
            mc_bridge=cfg.mc_bridge_enabled)
        http, own = await self._http()

        async def probe(name):
            if name == "cd2":
                cd = self._make_cd2(cfg)
                try:
                    info = await cd.get_system_info()
                    if not info.is_login or not info.system_ready:
                        raise ProviderError("CD2 未登录或系统未就绪")
                finally:
                    await cd.close()
            elif name == "cookie_115":
                resp = await Client(self, http, cfg).get("https://webapi.115.com/files",
                    params={"cid": 0, "limit": 1}, headers={"Cookie": cfg.cookie_115})
                if not resp.json().get("state"):
                    raise ProviderError("115 会话失效，请重新扫码")
            elif name == "tg":
                client, close = await self._tg_client(cfg)
                try:
                    await test_tg_proxy_latency(Client(self, client, cfg), channel=cfg.tg_channels[0],
                                                using_proxy=bool(cfg.tg_proxy.strip()))
                finally:
                    if close:
                        await client.aclose()
            elif name == "pansou":
                await Client(self, http, cfg).get(cfg.pansou_url.rstrip("/") + "/api/health")
            elif name == "re0":
                await Re0(self, http, cfg).probe()
            elif name == "mc_bridge":
                caps = self._mc_ops_capabilities()
                if not all(caps.values()):
                    raise ProviderError("缺少 MC 订阅宿主权限，请重新批准插件权限")
                recs = await self._load_mc_bridge_records()
                stranded = sum(1 for r in recs.values() if r.get("paused_by_plugin"))
                if stranded > 0:
                    raise ProviderError("存在遗留暂缓订阅，请点击安全恢复")
            else:
                await Nullbr(self, http, cfg).search(dict(kind="movie", tmdb_id=550, test=True))

        async def check(name):
            row = dict(configured=bool(configured[name]), connected=None, latency_ms=None,
                       last_error="")
            if name in self.circuits:
                row.update(self.circuits[name].snapshot())
                if row['circuit_state'] != 'closed':
                    row['last_error'] = '片源冷却中' if row['circuit_state'] == 'open' else '等待搜索试探'
                    return row
            if not row["configured"]:
                self.health_errors.pop(name, None)
                return row
            start = time.monotonic()
            try:
                async with asyncio.timeout(6):
                    await probe(name)
                row["connected"] = True
                self.health_errors.pop(name, None)
            except Exception as exc:
                row["connected"] = False
                row["last_error"] = self.health_errors[name] = safe_error(exc)
                row['diagnostic'] = diagnose(exc)
            row["latency_ms"] = round((time.monotonic() - start) * 1000)
            return row

        try:
            rows = await asyncio.gather(*(check(n) for n in configured))
            return dict(zip(configured, rows))
        finally:
            if own:
                await http.aclose()


# Historical provider and transport errors are untrusted. Even a partial upstream
# response can contain a URL or a credential, so only return constant messages.
_RULES = (
    (('熔断', '冷却', '退避'), 'circuit', '熔断', '片源暂时冷却', '等待自动恢复或由管理员在体检区重置'),
    (('数据过大', '内容过大'), 'size', '容量', '单条记录超出大小限制', '缩减内容后重试'),
    (('参数', '格式', '范围内', '重复选择'), 'validation', '输入', '请求参数无效', '核对输入内容和允许范围'),
    (('管理员',), 'permission', '权限', '需要管理员权限', '请使用 MovieClaw 管理员账号操作'),
    (('目标库', '手选媒体库'), 'routing', '分库', '目标媒体库暂不可用', '刷新媒体库列表或改选可用库'),
    (('115open',), 'mount', '挂载', '/115open 直接转存不可用', '检查 115 Cookie 或切换到普通挂载'),
    (('401', '403', '授权', '凭据', 'token', 'cookie', '权限', '登录'), 'auth', '授权',
     '服务未授权或登录已过期', '检查 API Token、会话和目录权限'),
    (('429', '限流', '受限', '频繁'), 'rate_limit', '限流', '数据源请求过于频繁', '稍后重试或增大请求间隔'),
    (('预算', '积分', '扣费'), 'budget', '积分', '积分或预算条件未满足', '核对今日预算和待确认记录'),
    (('timeout', '超时', 'timed out'), 'timeout', '超时', '连接或读取超时', '检查服务可用性并稍后重试'),
    (('网络', '代理', 'tls', '连接', 'connect'), 'network', '网络', '网络连接失败', '检查代理、地址和证书'),
    (('挂载', '目录', '媒体库', '路径'), 'routing', '分库', '媒体库或挂载路径不可用', '核对媒体库与根目录映射'),
    (('不存在',), 'not_found', '订阅', '订阅不存在', '刷新订阅列表'),
    (('离线任务',), 'offline', '离线', '单集检查无法接管离线任务', '等待常规检查处理离线任务'),
    (('配置',), 'config', '配置', '服务配置不完整', '检查来源与系统设置'),
    (('分享', '转存', 'cd2'), 'transfer', '转存', '分享或转存失败', '检查分享有效期和暂存空间'),
    (('',), 'unknown', '异常', '订阅处理失败', '运行体检并核对来源配置'),
)


def diagnose(error):
    if isinstance(error, Exception):
        error = safe_error(error)
    text = str(error).lower()
    # Already normalized records must keep their original category on later reads.
    for _, category, label, reason, suggestion in _RULES:
        if text == (reason + '，' + suggestion).lower():
            return dict(category=category, label=label, reason=reason, suggestion=suggestion)
    for patterns, category, label, reason, suggestion in _RULES:
        if any(p in text for p in patterns):
            return dict(category=category, label=label, reason=reason, suggestion=suggestion)


def message(error):
    info = diagnose(error)
    return info['reason'] + '，' + info['suggestion']


def subscription_view(sub):
    errors = sub.get('provider_errors') or {}
    failure = sub.get('last_error') or next((e for e in errors.values() if e and e != '未配置 PanSou'), '')
    view = dict(sub)
    if view.get('share_password'):
        view['share_password'] = '***'
    return dict(view, last_error=message(failure) if failure else '',
                diagnostic=diagnose(failure) if failure else None,
                provider_errors={k: message(v) for k, v in errors.items() if k in ('tg', 'pansou', 'nullbr', 're0')})
