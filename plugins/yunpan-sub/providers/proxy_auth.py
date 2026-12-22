"""HDHive / Symedia open-proxy signed client (one-click authorization).

Protocol reverse-engineered from the Symedia HDHive plugin: a short-lived
signed session is opened with a server secret, then every request carries
HMAC-SHA256 headers derived from an HKDF session key. Only the resulting
``userid`` + ``proxy_user_key`` need to be persisted locally.
"""
import hashlib
import hmac
import json
import secrets
import time
from urllib.parse import urlencode, urlsplit

from . import ProviderError

DEFAULT_PROXY_BASE = 'https://hdhive.symedia.top'
# Public image-baked secret shared by every Symedia HDHive install; the
# setting ``re0_proxy_secret`` overrides it. Never log it.
DEFAULT_PROXY_SECRET = 'qXo2bETzfGpJlIBiEkRLGqnB3oY1Sb9NiHrALR5_ggdlnr8409MbApGVZbKrAr3X'
_EMPTY_SHA256 = hashlib.sha256(b'').hexdigest()


def _hkdf_sha256(ikm: bytes, salt: bytes, info: bytes, length: int) -> bytes:
    if not salt:
        salt = b'\x00' * hashlib.sha256().digest_size
    prk = hmac.new(salt, ikm, hashlib.sha256).digest()
    out, block, counter = b'', b'', 1
    while len(out) < length:
        block = hmac.new(prk, block + info + bytes([counter]), hashlib.sha256).digest()
        out += block
        counter += 1
    return out[:length]


def _proof(secret: str, label: str, nonce: str) -> str:
    return hmac.new(secret.encode(), f'hdhive-openproxy-proof\n{label}\n{nonce}'.encode(),
                    hashlib.sha256).hexdigest()


def derive_session_key(secret: str, client_nonce: str, server_nonce: str) -> bytes:
    return _hkdf_sha256(secret.encode(),
                        f'hdhive-openproxy-session:{client_nonce}:{server_nonce}'.encode(),
                        b'hdhive-openproxy-session-key', 32)


def sign_request(session_key: bytes, method: str, path: str, session_id: str,
                 sequence: int, body_sha256: str, proxy_user_key: str) -> str:
    msg = f'{method.upper()}\n{path}\n{session_id}\n{sequence}\n{body_sha256}\n{proxy_user_key}'
    return hmac.new(session_key, msg.encode(), hashlib.sha256).hexdigest()


def new_proxy_user_key() -> str:
    return secrets.token_urlsafe(24)[:32]


class ProxyClient:
    """Signed proxy client. One instance per operation; handshake is cheap."""

    def __init__(self, http_client, base: str, secret: str, proxy_user_key: str):
        self.client, self.base = http_client, base.rstrip('/')
        self.secret = secret or DEFAULT_PROXY_SECRET
        self.user_key = proxy_user_key
        self.session_id = ''
        self.session_key = b''
        self.sequence = 0
        self.expires_at = 0

    async def _handshake(self):
        client_nonce = secrets.token_urlsafe(24)
        resp = await self.client.request(
            'POST', self.base + '/api/v1/auth/session',
            json={'client_nonce': client_nonce, 'client_proof': _proof(self.secret, 'client', client_nonce)})
        data = resp.json()
        if isinstance(data, dict) and data.get('success') is False:
            raise ProviderError('影巢代理会话建立失败，请稍后重试')
        payload = data.get('data', data) if isinstance(data, dict) else {}
        if not payload.get('session_id') or not payload.get('server_nonce'):
            raise ProviderError('影巢代理会话建立失败，请稍后重试')
        self.session_id = str(payload['session_id'])
        self.session_key = derive_session_key(self.secret, client_nonce, str(payload['server_nonce']))
        self.sequence = 0
        self.expires_at = time.time() + max(60, int(payload.get('expires_in') or 21600) - 60)

    def _headers(self, method: str, path: str, body: bytes) -> dict:
        self.sequence += 1
        body_sha = hashlib.sha256(body).hexdigest()
        return {
            'X-Proxy-Session': self.session_id,
            'X-Proxy-Sequence': str(self.sequence),
            'X-Proxy-Body-SHA256': body_sha,
            'X-Proxy-User-Key': self.user_key,
            'X-Proxy-Signature': sign_request(self.session_key, method, path, self.session_id,
                                              self.sequence, body_sha, self.user_key),
        }

    async def request(self, method: str, path: str, body=None, params=None):
        if not self.session_id or time.time() > self.expires_at:
            await self._handshake()
        url_path = path + ('?' + urlencode(params) if params else '')
        for attempt in range(2):
            raw = b'' if body is None else json.dumps(body, separators=(',', ':')).encode()
            headers = self._headers(method, url_path, raw)
            try:
                resp = await self.client.request(method, self.base + url_path,
                                                 headers=headers,
                                                 content=raw if body is not None else None,
                                                 params=None)
            except ProviderError:
                if attempt == 0:
                    await self._handshake()
                    continue
                raise
            data = resp.json()
            if isinstance(data, dict) and data.get('success') is False:
                if attempt == 0:
                    await self._handshake()
                    continue
                raise ProviderError('影巢代理请求失败，请稍后重试')
            if isinstance(data, dict) and 'data' in data:
                return data['data']
            return data
        raise ProviderError('影巢代理请求失败，请稍后重试')
