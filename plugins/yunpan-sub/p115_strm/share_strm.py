"""Validation and stable identity for 115 share mappings."""
import hashlib
import json
import re
from pathlib import PurePosixPath
from urllib.parse import parse_qs, urlsplit


def parse_share_url(raw_url: str, receive_code: str = '') -> tuple[str, str]:
    if not isinstance(raw_url, str) or not isinstance(receive_code, str):
        raise ValueError('分享链接和提取码必须为字符串')
    code, password = raw_url.strip(), receive_code.strip()
    if any(ord(ch)<32 for ch in raw_url):
        raise ValueError('请输入有效的 115 分享链接')
    if '/' in code:
        url = urlsplit(code if '://' in code else 'https://' + code)
        match = re.fullmatch(r'/s/([a-zA-Z0-9]+)/?', url.path)
        if (url.scheme not in ('http', 'https') or not match or
                not re.fullmatch(r'(?:www\.)?(?:115\.com|115cdn\.com|anxia\.com)', url.netloc.lower())):
            raise ValueError('请输入有效的 115 分享链接')
        code = match[1]
        query = parse_qs(url.query, keep_blank_values=True)
        codes = [v for k in ('password', 'pwd', 'receive_code', 'access_code') for v in query.get(k, [])]
        if url.fragment:
            codes.append(url.fragment.removeprefix('pwd='))
        if any(not re.fullmatch('[a-zA-Z0-9]{4}', v) for v in codes) or len(set(codes)) > 1:
            raise ValueError('分享提取码格式错误或冲突')
        password = password or next(iter(codes), '')
    if not re.fullmatch('[a-zA-Z0-9]{1,64}', code):
        raise ValueError('分享码必须为 1 到 64 位字母或数字')
    if password and not re.fullmatch('[a-zA-Z0-9]{4}', password):
        raise ValueError('分享提取码必须为 4 位字母或数字')
    return code, password


_TV_DIR_RE = re.compile(
    r'^(?:season\s*\d{1,2}|s\d{1,2}|specials?|sps?|ova|oad|第\s*[0-9一二三四五六七八九十两百]+\s*季)$',
    re.I,
)
_TV_SEGMENT_RE = re.compile(
    r'(?:'
    r'(?<![a-z0-9])s\d{1,2}\s*e\d{1,3}(?!\d)'
    r'|(?<![a-z0-9])s\d{1,2}\s*[-~～]\s*s?\d{1,2}(?!\d)'
    r'|(?<![a-z0-9])\d{1,2}x\d{2,3}(?!\d)'
    r'|第\s*[0-9一二三四五六七八九十两百]+\s*[季集话話]'
    r'|[全共]\s*\d{1,4}\s*集'
    r'|[0-9一二三四五六七八九十]+\s*[-~～]\s*[0-9一二三四五六七八九十]+\s*季'
    r'|(?:^|[\s._\-\[\(（【])(?:ep?\d{2,3}|e\d{2,3})(?=$|[\s._\-\]\)）】])'
    r')',
    re.I,
)


def is_share_tv_relpath(rel_path: str) -> bool:
    """Detect whether a shared video's relative path looks like a TV episode."""
    parts = PurePosixPath(str(rel_path or '')).parts
    if not parts:
        return False
    for parent in parts[:-1]:
        if _TV_DIR_RE.match(parent.strip()) or _TV_SEGMENT_RE.search(parent):
            return True
    stem = PurePosixPath(parts[-1]).stem
    return bool(_TV_SEGMENT_RE.search(stem))


def _validate_share_dir(path, label: str) -> str:
    if not isinstance(path, str):
        raise ValueError(f'请填写{label}')
    path = path.strip()
    root = PurePosixPath(path)
    if (not root.is_absolute() or root.anchor != '/' or not root.name or '..' in root.parts
            or chr(92) in path or any(ord(c) < 32 for c in path)):
        raise ValueError(f'{label}必须是非根目录的容器内绝对路径，不能含 ..')
    return str(root)


def share_mapping_specs(raw: str) -> list[dict]:
    if not isinstance(raw, str): raise ValueError('分享映射必须是 JSON 数组')
    if not raw.strip(): return []
    try: entries = json.loads(raw)
    except ValueError: raise ValueError('分享映射不是合法 JSON') from None
    if not isinstance(entries, list) or len(entries) > 8:
        raise ValueError('分享映射必须为数组，最多 8 条')
    specs = []
    for row in entries:
        if not isinstance(row, dict): raise ValueError('每条分享映射必须是对象')
        code, password = parse_share_url(row.get('share_code'), row.get('receive_code', ''))
        cid = str(row.get('share_cid', row.get('cid', '0')))
        if 'cid' in row:
            alias = str(row['cid'])
            if not re.fullmatch('[0-9]{1,20}', alias) or not re.fullmatch('[0-9]{1,20}', cid) or int(alias) != int(cid):
                raise ValueError('分享目录 CID 不正确或与 share_cid 冲突')
        if not re.fullmatch('[0-9]{1,20}', cid): raise ValueError('分享目录 CID 必须为数字')
        name = row.get('name', '')
        if not isinstance(name, str) or len(name.strip()) > 40: raise ValueError('分享名称最长 40 字')
        name = name.strip()
        if name and any(s['name'] == name for s in specs): raise ValueError('分享名称不能重复')
        root = _validate_share_dir(row.get('strm_directory'), '分享 STRM 目录')
        raw_tv = row.get('tv_strm_directory', '')
        if raw_tv is None:
            raw_tv = ''
        if not isinstance(raw_tv, str):
            raise ValueError('剧集分流目录格式不正确')
        tv_root = _validate_share_dir(raw_tv, '分享剧集分流目录') if raw_tv.strip() else ''
        item = dict(name=name, share_code=code, receive_code=password,
                    share_cid=str(int(cid)), strm_directory=root)
        if tv_root:
            item['tv_strm_directory'] = tv_root
        specs.append(item)
    return specs


def share_scope_key(spec):
    # Rotation of a password or a display name must not invalidate saved links.
    identity = [spec[k] for k in ('share_code', 'share_cid', 'strm_directory')]
    return hashlib.sha256(json.dumps(identity).encode()).hexdigest()[:20]
