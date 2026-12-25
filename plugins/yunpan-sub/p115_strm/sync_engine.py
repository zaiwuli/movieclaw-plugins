"""Snapshot-based incremental STRM writes through MovieClaw's approved file interface."""
import asyncio
import errno
import hashlib
import inspect
import json
import os
import re
import time
import uuid
import zlib
from weakref import WeakValueDictionary
from .share_strm import share_mapping_specs,share_scope_key,is_share_tv_relpath
from itertools import islice
from pathlib import PurePosixPath
from urllib.parse import quote,parse_qs,urlsplit
import httpx
from .drive_api import DEFAULT_PLUGIN_ID,DriveError,LimitError,ThrottleError,rebase_url,SIDECAR_MAX,http_transport,cdn_headers
from .runlog import log_event

VIDEO={'.mkv','.mp4','.avi','.mov','.m4v','.ts','.m2ts','.wmv','.flv','.webm','.mpg','.mpeg','.iso'}
SUBTITLE={'.srt','.ass','.ssa','.vtt','.sub','.idx'}
SHARE_SUBTITLE_EXTS=SUBTITLE|{'.sup'}
# Sidecars ride along with a same-stem video; folder-level names match any video in the directory.
SIDECAR=SHARE_SUBTITLE_EXTS|{'.nfo','.jpg','.jpeg','.png','.webp','.tbn'}
# 2.7.5: artwork sub-folders that belong to the folder above them.
EXTRA_DIRS={'extrafanart','extrathumbs'}
# Manifest keys of standalone sidecar records (images/NFO/subtitles).
SIDE='\u00a7'
SPECIAL={'poster.jpg','fanart.jpg','folder.jpg','cover.jpg','movie.nfo','tvshow.nfo'}


async def start_targeted_scan(ops, args, retry_delay, timeout=None):
    """Retry a busy library once, without exposing host errors or expanding the scan."""
    for attempt in range(2):
        try:
            request = ops.call('library.scan.start', args)
            result = await asyncio.wait_for(request, timeout) if timeout is not None else await request
            if not isinstance(result, dict) or result.get('ok') is not False:
                return True
            error = ' '.join(str(result.get(key, '')) for key in (
                'error', 'message', 'detail', 'reason', 'status', 'status_code', 'code', 'error_code')).lower()
        except Exception as exc:
            status = getattr(exc, 'status_code', None) or getattr(getattr(exc, 'response', None), 'status_code', None)
            error = f'{status} {exc}'.lower()
        if attempt or not any(key in error for key in ('409', 'conflict', '正在扫描', 'already scanning')):
            return False
        await asyncio.sleep(retry_delay)


def is_name_too_long(exc):
    if isinstance(exc,OSError) and getattr(exc,'errno',None)==errno.ENAMETOOLONG:
        return True
    if isinstance(exc,RuntimeError) and not isinstance(exc,PermissionError):
        msg=str(exc)
        return '[Errno 36]' in msg or 'File name too long' in msg
    return False


def is_db_locked(exc):
    """Detect transient SQLite write-lock contention surfaced via host RPC."""
    msg=str(exc or '').lower()
    return 'database is locked' in msg or 'database is busy' in msg or 'database table is locked' in msg


async def store_set_retry(store,key,value,*,secret=False,best_effort_only=False,retries=5):
    """Persist a plugin_data key with bounded backoff on transient SQLite lock contention."""
    delays=(0.3,0.7,1.5,2.5,4.0)
    last=None
    attempts=max(1,int(retries))
    for i in range(attempts):
        try:
            if secret:return await store.set(key,value,secret=True)
            return await store.set(key,value)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if not is_db_locked(e):
                if best_effort_only:return None
                raise
            last=e
            if i+1>=attempts:break
            await asyncio.sleep(delays[min(i,len(delays)-1)])
    if best_effort_only:return None
    raise last


async def store_delete_retry(store,key,*,best_effort_only=False,retries=5):
    delays=(0.3,0.7,1.5,2.5,4.0)
    last=None
    attempts=max(1,int(retries))
    for i in range(attempts):
        try:
            return await store.delete(key)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if not is_db_locked(e):
                if best_effort_only:return None
                raise
            last=e
            if i+1>=attempts:break
            await asyncio.sleep(delays[min(i,len(delays)-1)])
    if best_effort_only:return None
    raise last


def prior_conflict_rank(prior):
    """Reconstruct conflict_rank tuple from a saved manifest record's fingerprint."""
    if not isinstance(prior,dict):return None
    fp=prior.get('fingerprint')
    if not isinstance(fp,(list,tuple)) or len(fp)<4:return None
    try:size=int(fp[0] or 0)
    except (TypeError,ValueError):size=0
    m=fp[3] or 0
    try:m=int(m)
    except (TypeError,ValueError):
        try:m=float(m)
        except (TypeError,ValueError):m=0
    return (size,m,str(fp[2] or ''))


def video_exts(cfg):
    """Configured video suffixes (comma separated); falls back to the built-in set."""
    raw=getattr(cfg,'video_suffixes','') or ''
    exts={'.'+part.strip().lstrip('.').lower() for part in raw.split(',') if part.strip()}
    return exts or VIDEO


def scope_key(mapping):
    return hashlib.sha256(json.dumps(mapping.model_dump(),sort_keys=True).encode()).hexdigest()[:20]


def conflict_rank(item):
    """Deterministic order for same-name conflicts: bigger file wins, then newer, then pickcode.

    Bigger usually means the real feature (a re-encode/sample next to it is smaller);
    the total order keeps the winner stable across runs so the manifest never flaps.
    """
    try:size=int(item.get('size') or 0)
    except (TypeError,ValueError):size=0
    m=item.get('mtime') or 0
    try:m=int(m)
    except (TypeError,ValueError):
        try:m=float(m)
        except (TypeError,ValueError):m=0
    return (size,m,str(item.get('pickcode') or ''))


def human_size(n):
    try:n=float(n or 0)
    except (TypeError,ValueError):n=0
    if n>=1024**3:return '%.1f GB'%(n/1024**3)
    if n>=1024**2:return '%.1f MB'%(n/1024**2)
    if n>=1024:return '%.1f KB'%(n/1024)
    return '%d B'%n


def safe_relative(path):
    p=PurePosixPath(path)
    if p.is_absolute() or not p.parts or any(v in ('.','..') for v in path.split('/')) or '\\' in path or '\x00' in path:
        raise DriveError('文件路径不安全，同步已停止')
    return p


async def atomic_write(files,path,content,dir_cache=None,*,prior_hash=None):
    """Write one file atomically (temp + rename) through the host file API.

    dir_cache (2.4.0) remembers directories already created during this run:
    every STRM write used to pay its own makedirs roundtrip even though its
    siblings had just created that exact directory, so a directory with 10
    videos cost 10 redundant IPC roundtrips that competed with the walk's own
    requests on a big library.
    """
    directory=os.path.dirname(path)
    cache=dir_cache if dir_cache is not None else set()
    async def write():
        temp=os.path.join(directory,'.p115-'+uuid.uuid4().hex+'.tmp')
        ok=False
        try:
            out=await files.open(temp,'wb')
            def dump():
                with out:out.write(content);out.flush()
            await asyncio.to_thread(dump)
            # A listing can be stale. Recheck the destination after any download.
            if prior_hash is None:
                if await safe_exists(files,path) is not False:return False
            else:
                limit=65536 if path.lower().endswith('.strm') else SIDECAR_MAX
                raw=await protected_read(files,path,limit)
                if raw is None or hashlib.sha256(raw).hexdigest()!=prior_hash:return False
            await files.rename(temp,path);ok=True
            return True
        finally:
            if not ok:
                await best_effort(files.remove(temp))
    if directory not in cache:
        await files.makedirs(directory);cache.add(directory)
    try:
        return await write()
    except FileNotFoundError:
        cache.discard(directory)
        await files.makedirs(directory);cache.add(directory)
        return await write()


async def safe_exists(files,path,exists=None):
    """False means absent. None means unknown and must never enable writes."""
    try:
        value=await asyncio.wait_for((exists or files.exists)(path),2)
        return value if isinstance(value,bool) else None
    except FileNotFoundError:return False
    except asyncio.CancelledError:raise
    except Exception:return None


best_effort_exists=safe_exists


async def protected_read(files,path,limit=65536):
    """A failed or oversized read is never a valid ownership proof."""
    try:
        data=await read_bytes(files,path,limit+1)
        return data if len(data)<=limit else None
    except asyncio.CancelledError:raise
    except Exception:return None


async def read_small(files,path):
    f=await files.open(path,'rb')
    with f:return await asyncio.to_thread(f.read,65537)


async def read_bytes(files,path,limit):
    f=await files.open(path,'rb')
    with f:return await asyncio.to_thread(f.read,limit)


async def best_effort(coro):
    """Best-effort persist during cancellation. Dispose freezes the runner's message
    loop, so an RPC issued while unwinding can never be answered; cap the wait and
    move on instead of hanging plugin shutdown."""
    try:await asyncio.wait_for(coro,2)
    except Exception:pass
    except asyncio.CancelledError:pass


class PlayIndex:
    """fid -> {pickcode, name} for the /play route (2.7.3).

    Up to 2.7.2 every STRM cost its own host store write ('play:<fid>'). Now
    records collect in memory and are written in 1024 shards
    ('playx:<nnn>'), so a 20k-file first sync costs ~1k shard writes
    instead of 20k, and an incremental run touches a handful. A registry
    ('playx-index') lists shards that exist, so a brand-new shard is written
    without a pointless read first. The /play route
    reads pending records straight from memory, so a freshly written STRM is
    playable before its shard is flushed; legacy 'play:<fid>' keys from older
    versions are still read."""
    FLUSH_AT=3000
    SHARD_MAX=60000
    SHARDS=1024
    def __init__(self,store):
        self.store=store;self.pending={};self.dropped=set();self.lock=asyncio.Lock()
        self.known=None  # shard keys that exist (from 'playx-index')
    @classmethod
    def shard(cls,fid):return 'playx:%03x'%(int(fid[:4],16)%cls.SHARDS)
    def put(self,fid,record):
        self.pending[fid]=record;self.dropped.discard(fid)
    def drop(self,fid):
        self.pending.pop(fid,None);self.dropped.add(fid)
    def due(self):return len(self.pending)+len(self.dropped)>=self.FLUSH_AT and not self.lock.locked()
    async def get(self,fid):
        if fid in self.pending:return self.pending[fid]
        if fid in self.dropped:return None
        shard=await self.store.get(self.shard(fid),default=None)
        if isinstance(shard,dict) and isinstance(shard.get(fid),dict):return shard[fid]
        return await self.store.get('play:'+fid)
    async def flush(self):
        async with self.lock:
            if not self.pending and not self.dropped:return
            pending=dict(self.pending);dropped=set(self.dropped)
            groups={}
            for fid in set(pending)|dropped:groups.setdefault(self.shard(fid),[]).append(fid)
            if self.known is None:
                idx=await self.store.get('playx-index',default=None)
                self.known=set(idx) if isinstance(idx,list) else set()
            if not set(groups)<=self.known:
                # Register new shards BEFORE writing them: an unregistered shard
                # would later be overwritten without being read.
                self.known|=set(groups)
                await store_set_retry(self.store,'playx-index',sorted(self.known))
            gate=asyncio.Semaphore(4)
            async def one(sk,fids):
                async with gate:
                    # A migrated store may contain shards without a complete directory.
                    cur=await self.store.get(sk,default={})
                    if not isinstance(cur,dict):cur={}
                    for fid in fids:
                        if fid in pending:cur[fid]=pending[fid]
                        else:cur.pop(fid,None)
                    overflow={}
                    while cur and len(json.dumps(cur,ensure_ascii=False).encode())>self.SHARD_MAX:
                        fid=next(iter(cur));overflow[fid]=cur.pop(fid)
                    protected=any(r.get('source')=='share' for r in cur.values() if isinstance(r,dict))
                    await store_set_retry(self.store,sk,cur,secret=protected)
                    for fid,rec in overflow.items():
                        await store_set_retry(self.store,'play:'+fid,rec,secret=rec.get('source')=='share')
                    for fid in fids:
                        if fid in dropped:
                            try:await store_delete_retry(self.store,'play:'+fid,best_effort_only=True)
                            except Exception:pass
            await asyncio.gather(*(one(sk,f) for sk,f in groups.items()))
            for fid,rec in pending.items():
                if self.pending.get(fid) is rec:del self.pending[fid]
            self.dropped-=dropped


# Any link this plugin (or legacy p115-library) signs:
# /api/v1/plugins/(yunpan-sub|p115-library)/play/<24 hex>.
OUR_LINK=re.compile(rb'/plugins/(?:yunpan-sub|p115-library)/play/[0-9a-f]{24}(?:[?#\s]|$)')


def strm_is_ours(raw,fid,expected,prior=None,path=None):
    """Recognize a link, but require a prior hash whenever authorizing a write."""
    if raw is None:return False
    if prior is not None or path is not None:
        return (isinstance(prior,dict) and prior.get('path')==path
                and hashlib.sha256(raw).hexdigest()==prior.get('url_hash'))
    match=OUR_LINK.search(raw)
    return bool(match and re.fullmatch('[0-9a-f]{24}',fid) and ('/play/'+fid).encode() in match.group())


class SyncEngine:
    # Depth of the walk → writer queue (2.4.0). Bounded on purpose: a paced but
    # unthrottled enumerator must never buffer the whole library in memory
    # while the writer falls behind. 2.6.0: widened for parallel writers.
    WRITE_QUEUE=256
    # 2.6.0: parallel STRM writers. apply() is safe to run concurrently --
    # conflict arbitration already happens in produce() (single-threaded), and
    # every shared read-modify-write inside apply() completes before its first
    # await, so asyncio's cooperative scheduling never interleaves them.
    # 2.7.2: 16 writers, each owning one shard queue (an output path always
    # hashes to the same writer, so a same-name replacement during streaming
    # can never race the earlier candidate's write).
    WRITERS=16
    SHARD_QUEUE=64
    STATUS_KEY='sync-status'
    # 2.7.0: time-based progress log (was every 10 files, which flooded the
    # 100-entry run log and cost two store roundtrips per 10 files).
    PROGRESS_LOG_SECONDS=20.
    # 2.7.4: progress checkpoint cadence (see sync_mapping.save_progress).
    # 2.7.10: near-real-time -- a hard exit (container killed, OOM, host
    # restart) loses at most a few seconds of work.
    PROGRESS_SAVE_FILES=300
    PROGRESS_SAVE_SECONDS=3.
    PLAY_FLUSH_SECONDS=30.
    SIDECAR_RETRY_DELAYS=(1.,3.,0.)
    async def manifest_nodes(self,key):
        """Node key -> value, in manifest ORDER (pre-order, children left to
        right). 2.7.4: order matters -- progress checkpoints append nodes at
        the end, and a later node's record overrides an earlier one."""
        root=await self.store.get(key,default={'children':[]})
        if not isinstance(root,dict):root={'children':[]}
        nodes={}
        async def visit(level):
            values=await asyncio.gather(*(self.store.get(k,default={}) for k in level))
            for k,data in zip(level,values):
                if not isinstance(data,dict):data={}
                nodes[k]=data
                if data.get('children'):await visit(list(data['children']))
        children=list(root.get('children',[]))
        for i in range(0,len(children),64):await visit(children[i:i+64])
        return nodes
    async def load_manifest(self,key):
        nodes=await self.manifest_nodes(key)
        # Remember which node keys back this manifest so save_manifest does
        # not have to re-read every node just to learn their names.
        self._manifest_keys=getattr(self,'_manifest_keys',{});self._manifest_keys[key]=list(nodes)
        result={}
        for data in nodes.values():result.update(data.get('records',{}))
        return result
    @staticmethod
    def _chunk_records(data):
        chunk={};size=32
        for name,record in data.items():
            extra=len(json.dumps({name:record},ensure_ascii=False).encode())+2
            if extra>60000:raise DriveError('单个同步记录过大')
            if chunk and (size+extra>60000 or len(chunk)>=400):
                yield chunk;chunk={};size=32
            chunk[name]=record;size+=extra
        if chunk:yield chunk
    async def save_manifest(self,key,data):
        self.__dict__.setdefault('_tails',{}).pop(key,None)  # root is rewritten: no open tail
        cached=getattr(self,'_manifest_keys',{}).pop(key,None)
        old=cached if cached is not None else await self.manifest_nodes(key)
        indexes=[];generation=uuid.uuid4().hex;number=0
        async def put(value):
            nonlocal number
            node=key+':'+generation+':'+str(number);number+=1
            await store_set_retry(self.store,node,value)
            return node
        for chunk in self._chunk_records(data):indexes.append(await put({'records':chunk}))
        while len(indexes)>200:
            indexes=[await put({'children':indexes[i:i+200]}) for i in range(0,len(indexes),200)]
        await store_set_retry(self.store,key,{'children':indexes})
        for node in old:
            try:await store_delete_retry(self.store,node,best_effort_only=True)
            except Exception:pass
        self._manifest_keys=getattr(self,'_manifest_keys',{});self._manifest_keys.pop(key,None)
    APPEND_COMPACT=400
    async def append_manifest(self,key,delta):
        """Progress checkpoint (2.7.4; 2.7.10 near-real-time).

        Changed records go into a "tail" node at the END of the manifest (later
        nodes override earlier ones on load). The tail node is REWRITTEN on
        every save until it is full (~60 KB / 400 records); only then is a new
        tail started and the root list updated. So a save every few seconds
        costs one store write (two when a new tail begins) instead of a new
        node + root rewrite each time. Write order is node first, root second,
        so a crash at any instant leaves a loadable manifest."""
        if not delta:return None
        tails=self.__dict__.setdefault('_tails',{})
        tail=tails.get(key)
        if tail is None:
            root=await self.store.get(key,default={'children':[]})
            if not isinstance(root,dict):root={'children':[]}
            tail=tails[key]={'node':None,'records':{},'size':32,'children':list(root.get('children',[]))}
        new_nodes=[]
        for name,record in delta.items():
            extra=len(json.dumps({name:record},ensure_ascii=False).encode())+2
            if extra>60000:raise DriveError('单个同步记录过大')
            full=tail['node'] is None or ((tail['size']+extra>60000 or len(tail['records'])>=400) and name not in tail['records'])
            if full:
                if tail['node'] is not None:await store_set_retry(self.store,tail['node'],{'records':tail['records']})
                node=key+':a:'+uuid.uuid4().hex
                tail.update(node=node,records={},size=32);tail['children'].append(node);new_nodes.append(node)
            if name not in tail['records']:tail['size']+=extra
            tail['records'][name]=record
        await store_set_retry(self.store,tail['node'],{'records':tail['records']})
        if new_nodes:
            await store_set_retry(self.store,key,{'children':list(tail['children'])})
            cache=getattr(self,'_manifest_keys',{})
            if key in cache:cache[key].extend(new_nodes)
        return len(tail['children'])
    async def load_checkpoint(self,key):
        """Read the resume checkpoint (2.6.x). The host caps a plugin-data value
        at 64 KB, so a big library's done-dir set must be chunked: the root
        stores a node list, each node {'dirs': {...}} holds one slice. The
        legacy single-value {'done': {...}} is still read so a 2.6.0/2.6.1
        checkpoint that happened to stay under the cap is not lost."""
        root=await self.store.get(key,default={})
        if not isinstance(root,dict):return {}
        if isinstance(root.get('done'),dict):return dict(root['done'])
        done={}
        for nk in root.get('nodes') or []:
            node=await self.store.get(nk,default={})
            if isinstance(node,dict) and isinstance(node.get('dirs'),dict):
                done.update(node['dirs'])
        return done
    async def save_checkpoint(self,key,done):
        """Persist the done-dir set in chunks so a big library never blows the
        host's 64 KB per-value limit (2.6.2). Sorted for determinism; each
        chunk is a node {'dirs': {...}} under 60 KB; the root stores the node
        list and orphaned nodes are deleted."""
        done=dict(done)
        old=await self.store.get(key,default={})
        old_nodes=(old.get('nodes') or []) if isinstance(old,dict) else []
        nodes=[];chunk={};size=32;gen=uuid.uuid4().hex;num=0
        async def flush():
            nonlocal chunk,size,num
            if not chunk:return
            nk=key+':n:'+gen+':'+str(num);num+=1
            await self.store.set(nk,{'dirs':chunk})
            nodes.append(nk);chunk={};size=32
        for cid in sorted(done):
            extra=len(cid.encode())+8
            if chunk and size+extra>60000:await flush()
            chunk[cid]='1';size+=extra
        await flush()
        await self.store.set(key,{'nodes':nodes,'count':len(done),'at':int(time.time())})
        for nk in old_nodes:
            if nk not in nodes:
                try:await self.store.delete(nk)
                except Exception:pass
    async def clear_checkpoint(self,key):
        """Drop a checkpoint root plus every chunk node; returns whether one existed."""
        root=await self.store.get(key,default=None)
        if root is None:return False
        for nk in (root.get('nodes') or []) if isinstance(root,dict) else []:
            try:await self.store.delete(nk)
            except Exception:pass
        await self.store.delete(key);return True
    async def append_checkpoint(self,key,done,flushed_done):
        """Incrementally append the dirs that finished since the last flush
        (2.6.3). Rewriting every chunk on each completion was why the progress
        counter only seemed to move when a sync ended; appending one small node
        keeps the checkpoint fresh continuously. When too many nodes pile up,
        fall back to a full rewrite (which also compacts them)."""
        new=[cid for cid in done if cid not in flushed_done]
        if not new:return
        root=await self.store.get(key,default={})
        nodes=list((root.get('nodes') or []) if isinstance(root,dict) else [])
        if len(nodes)>32:
            await self.save_checkpoint(key,done)
            flushed_done.clear();flushed_done.update(done)
            return
        nk=key+':n:'+uuid.uuid4().hex+':'+str(len(nodes))
        await self.store.set(nk,{'dirs':{cid:done[cid] for cid in new}})
        nodes.append(nk)
        await self.store.set(key,{'nodes':nodes,'count':len(done),'at':int(time.time())})
        flushed_done.update(new)
    def __init__(self,cfg,drive,store,files,ops,routes,ctx,*,plugin_id:str=''):
        self.cfg,self.drive,self.store,self.files,self.ops,self.routes,self.ctx=cfg,drive,store,files,ops,routes,ctx
        self.plugin_id=plugin_id or getattr(drive,'plugin_id',DEFAULT_PLUGIN_ID) or DEFAULT_PLUGIN_ID
        self.lock=asyncio.Lock();self.cancelled=False;self.status={'state':'idle'}
        self.sidecar_hashes={}
        self.play_index=PlayIndex(store)
        self.share_locks=WeakValueDictionary()
        self.share_status=None
        self._scan_retry_delay = 6.0
        # Directories already created this run -- see atomic_write().
        self._dirs=set()
        # Counters are exact in memory; the store roundtrip is rate limited
        # (3.0s reduces SQLite contention on big libraries without affecting UX).
        self.FLUSH_INTERVAL=3.0;self._flushed=0.
        # 2.4.0: the drive layer announces throttled waits through these, so a
        # several-minute cooldown reads as "等待 115 冷却" instead of a hang.
        self.drive.on_wait=self.throttle_begin
        self.drive.on_resume=self.throttle_end
        self.drive.cancel_check=lambda:self.cancelled
        # 2.6.0: dedup marker for the every-10-files progress log line.
        self._last_logged=0
    async def throttle_begin(self,delay,attempt,attempts,reason):
        wait=int(round(delay))
        await self.report(flush=True,throttle_until=int(time.time())+wait,throttle_wait=wait,
                          throttle_count=attempt,throttle_limit=attempts,throttle_reason='115 请求被限速')
        try:
            await log_event(self.store,'warn','同步','115 限速（%s）：已自动等待 %d 秒后继续扫描并继续生成 STRM（第 %d/%d 次）。频繁出现请把「核心配置 → API请求间隔」调大（如 3~5 秒）'%('请求过于频繁',wait,attempt,attempts))
        except Exception:pass  # logging must never break the request layer
    async def throttle_end(self):
        await self.report(flush=True,throttle_until=0,throttle_wait=0)
    async def report(self,flush=False,**values):
        self.status.update(values)
        # Progress heartbeats (flush=False) must NEVER abort a long sync when
        # MovieClaw's SQLite is momentarily busy; terminal transitions (flush=True)
        # retry with backoff.
        now=time.monotonic()
        if flush or now-self._flushed>=self.FLUSH_INTERVAL:
            self._flushed=now
            await store_set_retry(self.store,self.STATUS_KEY,self.status,
                                  best_effort_only=not flush,retries=5 if flush else 1)
        return self.status
    async def run(self,mode='incremental',dry_run=False):
        if self.lock.locked():raise DriveError('已有同步正在运行')
        async with self.lock:
            self.cancelled=False;self.sidecar_hashes={};self._dirs=set();self._tails={};self._flushed=0.;self._last_logged=time.monotonic();self._pending_marked=set();self._run_mode=mode
            self.drive.throttle_stats={'waits':0,'waited':0.,'last':''}
            started=time.monotonic()
            async def finish(**values):
                # Every terminal state carries the elapsed time so the sync history
                # shows how long failed runs took too, not just successful ones.
                values['elapsed']=round(time.monotonic()-started,1)
                await self.report(flush=True,**values)
            await self.report(flush=True,state='running',mode=mode,dry_run=dry_run,running_at=int(time.time()),seen=0,written=0,unchanged=0,deleted=0,sidecars=0,conflicts=0,skipped=0,mappings=[],error='',scan_pending=False,throttle_until=0,throttle_wait=0,throttle_count=0,throttle_limit=0,throttle_reason='')
            try:
                for mapping in self.cfg.parsed_mappings:
                    await self.sync_mapping(mapping,mode,dry_run)
                waits=self.drive.throttle_stats
                if waits['waits']:
                    try:
                        await log_event(self.store,'warn','同步','本次同步遇到 115 限速 %d 次，累计等待 %.0f 秒后自动继续（未失败，STRM 已随扫描持续生成）'%(waits['waits'],waits['waited']))
                    except Exception:pass
                await finish(state='completed')
            except asyncio.CancelledError:
                # Keep what was written playable after「停止同步」: persist the
                # in-memory play records (bounded -- on plugin shutdown the host
                # may no longer answer).
                try:await asyncio.wait_for(self.play_index.flush(),30)
                except BaseException:pass
                await best_effort(finish(state='cancelled'));raise
            except PermissionError as e:
                try:await asyncio.wait_for(self.play_index.flush(),30)
                except Exception:pass
                message='同步写入被拒绝，请检查媒体库授权'
                await finish(state='failed',error=message)
                raise DriveError(message) from None
            except Exception as e:
                try:await asyncio.wait_for(self.play_index.flush(),30)
                except Exception:pass
                await finish(state='failed',error='同步失败，请检查目录、登录及网络')
                raise
            return dict(self.status)
    async def fetch_cloud_sidecar(self,pickcode):
        """Fetch a small cloud-only sidecar through 115's signed direct link.

        The CDN URL is bound to the UA that minted it (f=1) or to the account
        Cookie (f=3), and we are the fetcher -- so replay the signing UA and,
        for f=3 links, attach the account Cookie like alist's proxy mode.
        """
        # 2.7.8: pooled client, explicit timeouts, retries. Any failure is a
        # DriveError (the caller skips that one file and retries next run);
        # before, a raw httpx.ReadTimeout from one slow CDN file escaped and
        # failed the WHOLE sync.
        client=getattr(self,'_cdn',None)
        if client is None or client.is_closed:
            client=self._cdn=httpx.AsyncClient(transport=http_transport(self.plugin_id),trust_env=False,follow_redirects=True,
                timeout=httpx.Timeout(connect=15.,read=60.,write=15.,pool=60.))
        last='';fresh=False
        for attempt in range(3):
            if self.cancelled:raise asyncio.CancelledError()
            try:
                if fresh:
                    invalidate=getattr(self.drive,'invalidate_links',None)
                    if invalidate:invalidate(pickcode)
                    url,sign_ua,sign_headers=await self.drive.link_signed(pickcode,allow_cookie_url=True,fresh=True)
                else:
                    url,sign_ua,sign_headers=await self.drive.link_signed(pickcode,allow_cookie_url=True)
                # Replay the signing UA EXACTLY -- even when it is empty. Omitting the
                # header would let httpx send its python-httpx default and the CDN,
                # which binds f=1 links to the minting UA, would answer 403.
                headers=cdn_headers(url,sign_ua,sign_headers,self.cfg.cookie.get_secret_value())
                r=await client.get(url,headers=headers)
                if r.status_code==200:
                    data=r.content
                    if len(data)>SIDECAR_MAX:raise DriveError('附属文件超过大小限制')
                    return data
                last='HTTP %d'%r.status_code
                if r.status_code in (401,403,410):fresh=True  # link expired: re-sign
                elif r.status_code not in (408,429,500,502,503,504):break
            except asyncio.CancelledError:raise
            except DriveError as e:
                last=str(e)[:120]
                if '超过大小' in last:break
            except Exception as e:
                last='网络错误 '+type(e).__name__
            await asyncio.sleep(self.SIDECAR_RETRY_DELAYS[attempt])
        raise DriveError('附属文件下载失败（%s）'%last)
    def rebuild_play_records(self,mapping,records):
        sk=scope_key(mapping);n=0
        for rel,rec in records.items():
            if rel.startswith(SIDE) or not isinstance(rec,dict):continue
            fp=rec.get('fingerprint');rid=rec.get('id')
            if not rid or not isinstance(fp,list) or len(fp)<3 or not fp[2]:continue
            fid=hashlib.sha256((sk+':'+str(rid)).encode()).hexdigest()[:24]
            name=os.path.basename(str(rec.get('path') or rel))
            if name.endswith('.strm'):name=name[:-5]
            self.play_index.put(fid,{'pickcode':str(fp[2]),'name':name[:120]});n+=1
        return n
    async def play_fallback(self,fid):
        """/play/<fid> lookup of last resort (2.7.10). After a hard exit a STRM
        can be on disk (and in the saved progress) before its play record was
        flushed. Find it in the saved manifests, repair the play index and
        answer. Manifests are re-read at most every 10 minutes."""
        now=time.monotonic()
        rev=getattr(self.drive,'session_rev',0)
        cache=self.__dict__.get('_fallback')
        if cache is None or now-self.__dict__.get('_fallback_at',0)>600:
            cache={}
            try:mappings=list(self.cfg.parsed_mappings)
            except Exception:mappings=[]
            for mapping in mappings:
                sk=scope_key(mapping)
                nodes=await self.manifest_nodes('manifest:'+sk)
                records={}
                for data in nodes.values():records.update(data.get('records',{}))
                for rel,rec in records.items():
                    if rel.startswith(SIDE) or not isinstance(rec,dict):continue
                    fp=rec.get('fingerprint');rid=rec.get('id')
                    if not rid or not isinstance(fp,list) or len(fp)<3 or not fp[2]:continue
                    name=os.path.basename(str(rec.get('path') or rel))
                    cache[hashlib.sha256((sk+':'+str(rid)).encode()).hexdigest()[:24]]={'pickcode':str(fp[2]),'name':(name[:-5] if name.endswith('.strm') else name)[:120]}
            if rev!=getattr(self.drive,'session_rev',0):return None
            self._fallback=cache;self._fallback_at=now
        rec=cache.get(fid)
        if rec:
            self.play_index.put(fid,rec)
            if not self.lock.locked():
                try:await self.play_index.flush()
                except Exception:pass
        return rec
    async def mark_scan_pending(self,key):
        """Remember "this mapping changed on disk" so the run asks MovieClaw to
        rescan it (once per mapping per run). 2.7.13: only INCREMENTAL syncs
        notify the media library; a full sync just reports completion."""
        if getattr(self,'_run_mode','incremental')!='incremental':return
        marked=getattr(self,'_pending_marked',None)
        if marked is None:marked=self._pending_marked=set()
        if key in marked:return
        await self.store.set(key+':scan-pending',True);marked.add(key)
    async def pull_cloud_sidecars(self,base,folder,stem,record,old,key,dry_run,candidates,exists=None,trust=False):
        """Sync subtitles/NFO/posters that exist only in the cloud (qmediasync
        download_meta). They were usually uploaded by other clients, so the
        organized directory cannot supply them locally; fetch via direct link.
        Ownership rules: user-modified files are never touched,
        and the 115 sha1 identity is recorded so later runs detect upstream changes."""
        if not getattr(self.cfg,'sidecar_sync',False) or not candidates:return
        sc=record.setdefault('sidecars',{});cloud=record.setdefault('cloud',{})
        for rel,item in candidates:
            target_rel=rel.as_posix()
            if target_rel in sc:continue  # local organized copy already covers it
            try:target_path=os.path.join(base,*safe_relative(target_rel).parts)
            except DriveError:continue
            previous=(old or {}).get('sidecars',{}).get(target_rel)
            prior_id=(old or {}).get('cloud',{}) if isinstance(old,dict) else None
            prior_id=prior_id.get(target_rel) if isinstance(prior_id,dict) else None
            if not isinstance(prior_id,dict):prior_id=None
            present=await safe_exists(self.files,target_path,exists)
            if present is None:continue
            existing=None

            # 2.7.0: a clean previous run already recorded this sidecar's local
            # hash AND its 115 identity; when 115 still reports the same sha1
            # and the file is still there, trust the record instead of reading
            # the whole poster/NFO back every run (that read-back was MBs of
            # host IPC per movie on large libraries).
            if (existing is None and trust and previous and prior_id and item['sha1']
                    and prior_id.get('sha1')==item['sha1'] and present):
                sc[target_rel]=previous
                cloud[target_rel]={'sha1':item['sha1'],'size':item['size'],'mtime':item['mtime']}
                continue
            if present:
                raw=await protected_read(self.files,target_path,SIDECAR_MAX)
                if raw is None:continue
                existing=hashlib.sha256(raw).hexdigest()
                if existing!=previous:continue
            data=None
            if existing is None or not prior_id or not item['sha1'] or prior_id.get('sha1')!=item['sha1']:
                try:data=await self.fetch_cloud_sidecar(item['pickcode'])
                except DriveError:continue  # transient: retried on the next run
            if data is not None:
                digest=hashlib.sha256(data).hexdigest()
                if existing is None or digest!=existing:
                    if not dry_run:
                        await self.mark_scan_pending(key)
                        try:
                            if not await atomic_write(self.files,target_path,data,self._dirs,prior_hash=existing):continue
                        except Exception as e:
                            if is_name_too_long(e):
                                try:await log_event(self.store,'warn','同步','已跳过超长文件名附属文件（Errno 36），其余文件照常同步')
                                except Exception:pass
                                continue
                            raise
                    await self.report(sidecars=self.status.get('sidecars',0)+1)
                    sc[target_rel]=digest;self.sidecar_hashes[target_rel]=digest
                elif existing is not None:sc[target_rel]=existing
            elif existing is not None:sc[target_rel]=existing
            cloud[target_rel]={'sha1':item['sha1'],'size':item['size'],'mtime':item['mtime']}
    async def rewrite_origins(self, target_origin, old_origin='', dry_run=False, *, progress=None):
        """Read in bounded batches. Replace only the origin of a recorded signed link."""
        if self.lock.locked():
            raise DriveError('已有同步正在运行，请稍后再试')
        target_origin = (target_origin or '').strip().rstrip('/').lower()
        target = urlsplit(target_origin)
        if (target.scheme not in ('http', 'https') or not target.hostname or target.username is not None
                or target.path or target.query or target.fragment or target.port == 0):
            raise DriveError('目标地址无效')
        stats = dict(target=target_origin, dry_run=dry_run, scanned=0, rewritten=0, unchanged=0,
                     missing=0, modified=0, mismatched=0, foreign=0, failed=0, examples=[])
        dirs = set()

        async def visit(relative, record, base):
            stats['scanned'] += 1
            path = record.get('path', '') if isinstance(record, dict) else ''
            if (not isinstance(path, str) or not path.startswith(base + os.sep) or os.path.normpath(path) != path
                    or not path.lower().endswith('.strm')):
                stats['foreign'] += 1
                return
            try:
                raw = await read_small(self.files, path)
            except FileNotFoundError:
                stats['missing'] += 1
                return
            except Exception:
                stats['failed'] += 1
                return
            if hashlib.sha256(raw).hexdigest() != record.get('url_hash'):
                stats['modified'] += 1
                return
            # Never parse/re-encode the signed suffix (query order, escapes, filename).
            match = re.fullmatch(rb'(https?://[^/?#\s]+)(/[^\r\n]*)(\r?\n)?', raw, re.I)
            path_part = re.split(rb'[?#]', match[2], 1)[0] if match else b''
            if not match or b'@' in match[1] or not OUR_LINK.search(path_part) or any(c <= 32 for c in path_part):
                stats['foreign'] += 1
                return
            origin = match[1].decode('utf-8', 'replace').lower()
            if origin == target_origin:
                stats['unchanged'] += 1
                return
            if old_origin and origin != old_origin:
                stats['mismatched'] += 1
                return
            if len(stats['examples']) < 10:
                stats['examples'].append(origin+' → '+target_origin)
            if not dry_run:
                await finish_write(commit(relative, record, path, raw, match))
            else:
                stats['rewritten'] += 1

        async def commit(relative, record, path, raw, match):
            expected = target_origin.encode() + raw[match.end(1):]
            try:
                written = await atomic_write(self.files, path, expected, dirs, prior_hash=record['url_hash'])
            except Exception:
                stats['failed'] += 1
                return
            if not written:
                stats['modified'] += 1
                return
            record['url_hash'] = hashlib.sha256(expected).hexdigest()
            changed[relative] = record
            stats['rewritten'] += 1

        async with self.lock:
            manifests = []
            total = 0
            for mapping in self.cfg.parsed_mappings:
                library = await self.ops.call('library.get', {'library_id': mapping.library_id})
                root = library.get('primary_root')
                if not root or not os.path.isabs(root):
                    raise DriveError('媒体库没有有效的本地主根目录')
                base = os.path.join(root, *safe_relative(mapping.subdirectory).parts)
                key = 'manifest:' + scope_key(mapping)
                records = await self.load_manifest(key)
                manifests.append((key, base, records))
                total += sum(not rel.startswith(SIDE) for rel in records)

            def publish():
                if progress:
                    progress(total, stats)

            async def finish_write(work):
                # Keep atomic replacement and manifest hash updates together on cancel.
                pending = asyncio.ensure_future(work)
                try:
                    await asyncio.shield(pending)
                except asyncio.CancelledError:
                    await pending
                    raise

            publish()
            for key, base, records in manifests:
                changed = {}
                entries = ((rel, rec) for rel, rec in records.items() if not rel.startswith(SIDE))
                try:
                    while batch := list(islice(entries, 16)):
                        async with asyncio.TaskGroup() as group:
                            for rel, rec in batch:
                                group.create_task(visit(rel, rec, base))
                        publish()
                        if len(changed) >= 256:
                            await finish_write(self.append_manifest(key, changed))
                            changed.clear()
                        await asyncio.sleep(0)
                finally:
                    if changed:
                        await finish_write(self.append_manifest(key, changed))
                    publish()
            return stats

    async def sync_mapping(self,mapping,mode,dry_run):
        # Per-mapping counters for the sync history (1.7.8): snapshot the run totals
        # now and diff them at the end, so each mapping gets its own detail row.
        counters=('seen','written','unchanged','sidecars','deleted','conflicts','skipped')
        before={k:self.status.get(k,0) for k in counters}
        library=await self.ops.call('library.get',{'library_id':mapping.library_id})
        root=library.get('primary_root')
        if not root or not os.path.isabs(root):raise DriveError('媒体库没有有效的本地主根目录')
        base=os.path.join(root,*safe_relative(mapping.subdirectory).parts)
        if not dry_run:
            # Fail fast: probe the output directory BEFORE walking the cloud, and let the
            # host's PermissionError (which names the exact path and grant problem) reach
            # the user instead of dying mid-sync with a generic message.
            try:
                await self.files.makedirs(base)
                probe=os.path.join(base,'.p115-probe-'+uuid.uuid4().hex)
                out=await self.files.open(probe,'wb')
                with out:pass
                await best_effort(self.files.remove(probe))
            except PermissionError as e:
                detail=str(e).strip() or ('无法写入 '+str(base))
                raise DriveError('STRM 目录写入被拒绝：'+detail[:300]
                    +'。请检查：① STRM 目录必须位于 MovieClaw 已配置媒体库的目录之内（2.0.1 起插件只申请媒体库读写授权）——'
                    '在媒体库根下新建子目录即可被授权覆盖，无需在插件清单单独添加路径；若目录在媒体库之外，请把它移入库内，'
                    '或在 MovieClaw 插件授权中单独添加该绝对路径；'
                    '② 操作系统权限——服务器上该目录需允许 MovieClaw 运行用户写入（Linux 常见：目录属 root，需 chown 或 chmod）。') from None
        key='manifest:'+scope_key(mapping)
        previous=await self.load_manifest(key)
        if not isinstance(previous,dict):raise DriveError('同步记录损坏，请先检查插件私有数据')
        exts=video_exts(self.cfg)
        min_bytes=max(0,getattr(self.cfg,'min_video_mb',0) or 0)*1024*1024
        keep_suffix=bool(getattr(self.cfg,'strm_keep_suffix',False))
        link_format=getattr(self.cfg,'strm_link_format','pick_code')
        exist_policy=getattr(self.cfg,'strm_exist_policy','overwrite')
        fast=getattr(self.cfg,'sync_mode','normal')=='fast'
        # Same-name conflict policy (1.7.7): two different videos in one cloud
        # directory (e.g. X.mkv + X.mp4) both squeeze onto one STRM path when the
        # suffix is dropped.
        # 2.7.7: same-name videos always keep the bigger one -- the former
        # 'abort' policy (stop the whole sync over one duplicate) is retired.
        base_override=(getattr(self.cfg,'strm_base_url','') or '').strip()
        async def sign(path):
            # 2.3.1: with a user-set strm直连地址 a RELATIVE signed link is enough,
            # so the host's「外部访问地址」is not needed at all.
            try:
                signed=await self.routes.sign(self.ctx,path,absolute=not base_override)
            except ValueError:
                raise DriveError('MovieClaw 未配置外部访问地址（设置 → 应用），无法签发完整播放地址。'
                    '修复任选其一：① 在 MovieClaw「设置 → 应用」填写外部访问地址（如 http://IP:端口）；'
                    '② 在本插件「STRM配置 → strm直连地址」填写外网可达地址后重试同步') from None
            return rebase_url(signed,base_override)

        # 2.7.0 trusted fast path. A STRM's bytes are a pure function of
        # (signed /play/<fid> URL, link format). If the signer still produces
        # the same URL for a probe path as it did on the last CLEAN run, and a
        # file's 115 identity (id, size, sha1, pickcode, mtime) and target path
        # are unchanged, its previous record is still exactly right -- no
        # per-file sign RPC, no intent read/write, no play-record rewrite.
        # A run that did not finish clears `clean`, so the next run takes the
        # full verify path everywhere (that is what heals a crashed run).
        meta_key=key+':meta'
        url_sig=hashlib.sha256(json.dumps([await sign('/play/__p115_probe__'),link_format,exist_policy]).encode()).hexdigest()
        meta=await self.store.get(meta_key,default={}) or {}
        trust=isinstance(meta,dict) and meta.get('clean') is True and meta.get('url_sig')==url_sig and bool(previous)
        if not dry_run and isinstance(meta,dict) and meta.get('partial') and previous:
            # 2.7.10: the last run did not finish (stopped, failed or the plugin
            # was killed): records saved as progress may be newer than the last
            # play-index flush. Re-derive every play record from the manifest
            # so nothing written before the interruption is left unplayable.
            self.rebuild_play_records(mapping,previous)
        if not dry_run:await store_set_retry(self.store,meta_key,{'clean':False,'url_sig':url_sig})

        # Local existence through one listdir per directory instead of one
        # exists() RPC per file. Falls back to exists() if the host lacks it.
        # 2.7.3: a directory's contents are learned from its parent first --
        # one listdir of the STRM root tells which (movie) folders do not
        # exist yet, so a first sync pays no listdir for them at all, and a
        # folder known to exist needs no makedirs. Directory -> set of names,
        # or None when the directory is known to be absent. In-flight lookups
        # are shared between the parallel writers.
        listing={};inflight={};listdir=getattr(self.files,'listdir',None)
        async def dir_names(d):
            nonlocal listdir
            if d in listing:return listing[d]
            if d in inflight:return await asyncio.shield(inflight[d])
            async def load():
                parent=os.path.dirname(d)
                if d!=base and d.startswith(base+os.sep) and parent!=d:
                    pn=await dir_names(parent)
                    if pn is None or os.path.basename(d) not in pn:return None
                try:return set(await listdir(d))
                except FileNotFoundError:return None
            fut=asyncio.ensure_future(load());inflight[d]=fut
            try:names=await asyncio.shield(fut)
            finally:inflight.pop(d,None)
            listing.setdefault(d,names)
            if listing[d] is not None:self._dirs.add(d)  # exists: no makedirs needed
            return listing[d]
        async def exists(path):
            nonlocal listdir
            if listdir is None:return await self.files.exists(path)
            directory,name=os.path.split(path)
            try:names=await dir_names(directory)
            except FileNotFoundError:names=None
            return names is not None and name in names
        def dir_known_absent(path):
            return listdir is not None and listing.get(os.path.dirname(path),'?') is None
        def remember(path):
            # Record a write: the file, and every directory makedirs created.
            node=path
            while True:
                parent=os.path.dirname(node)
                if parent==node:break
                names=listing.get(parent)
                if names is None:
                    if parent in listing:listing[parent]=set()  # was absent, now created
                    else:break
                    names=listing[parent]
                names.add(os.path.basename(node))
                if parent==base or not parent.startswith(base):break
                node=parent

        winners={};current={};conflicts={};bad_entries=[];entries=0
        deferred_sidecars={};changed=[];foreign=[];deferred_new_strms={}
        sidecar_enabled=bool(getattr(self.cfg,'sidecar_sync',False))
        defer_new_strms=sidecar_enabled and bool(previous) and not dry_run

        # Checkpoint resume (2.6.x) only matters for the legacy per-directory
        # walk; the 2.7.0 fast scan lists the whole tree in a few dozen requests,
        # so it neither skips nor records directories.
        strategy=getattr(self.cfg,'scan_strategy','fast')
        use_scan=strategy!='legacy' and hasattr(self.drive,'scan')
        fast_walk=False
        ckpt_key='checkpoint:'+scope_key(mapping)
        done=await self.load_checkpoint(ckpt_key) if not (dry_run or use_scan) else {}
        done=dict(done or {})
        resume_skip=set(done) if mode=='full' else set()
        flushed_done=set(done)
        dir_pending={};parent_of={}

        async def mark_done(cid):
            if fast_walk:return
            node=cid;dirty=False
            while node is not None and node not in done:
                done[node]='1';dirty=True
                parent=parent_of.get(node)
                if parent:
                    dir_pending[parent]=dir_pending.get(parent,0)-1
                    if dir_pending.get(parent,0)>0:break
                node=parent
            if dirty and not dry_run:await self.append_checkpoint(ckpt_key,done,flushed_done)

        core=lambda r:{k:v for k,v in (r or {}).items() if k not in ('sidecars','cloud')}
        # 2.7.4 progress checkpoints. Until 2.7.3 the manifest was saved only
        # when a run completed, so a stopped/failed run left every written STRM
        # unrecorded and the next run re-verified all of them from scratch.
        # Now records that changed are appended to the manifest every
        # PROGRESS_SAVE_FILES files / PROGRESS_SAVE_SECONDS, and once more when
        # the run stops or fails -- the next run takes the trusted fast path
        # for everything already done.
        dirty_rels=set();progress={'saved':0,'at':time.monotonic()};progress_lock=asyncio.Lock()
        async def save_progress():
            if dry_run:return 0
            async with progress_lock:
                if not dirty_rels:return 0
                rels=list(dirty_rels)
                delta={}
                for rel in rels:
                    rec=current.get(rel)
                    if rec is None:continue
                    prior=previous.get(rel) or {}
                    rec=dict(rec)
                    if not rec.get('sidecars') and prior.get('sidecars'):rec['sidecars']=prior['sidecars']
                    if 'cloud' not in rec and prior.get('cloud'):rec['cloud']=prior['cloud']
                    delta[rel]=rec
                total=await self.append_manifest(key,delta)
                dirty_rels.difference_update(rels)
                progress['saved']+=len(delta);progress['at']=time.monotonic()
                if not progress.get('meta'):
                    # Once per run: the manifest now matches the disk for every
                    # record it holds (partial = a later run rebuilds play records).
                    await store_set_retry(self.store,meta_key,{'clean':True,'url_sig':url_sig,'at':int(time.time()),'partial':True})
                    progress['meta']=True
                if total and total>self.APPEND_COMPACT:
                    merged=dict(previous);merged.update({r:current[r] for r in current})
                    await self.save_manifest(key,merged)
                return len(delta)
        async def maybe_save_progress():
            now=time.monotonic()
            if (not dry_run and (self.play_index.pending or self.play_index.dropped) and not self.play_index.lock.locked()
                    and now-progress.get('play_at',0)>=self.PLAY_FLUSH_SECONDS):
                progress['play_at']=now;await self.play_index.flush()
            if not dirty_rels or progress_lock.locked():return
            if len(dirty_rels)>=self.PROGRESS_SAVE_FILES or now-progress['at']>=self.PROGRESS_SAVE_SECONDS:
                await save_progress()
        async def apply(item,relative,source):
            if self.cancelled:raise asyncio.CancelledError()
            path=os.path.join(base,*safe_relative(relative).parts)
            fid=hashlib.sha256((scope_key(mapping)+':'+item['id']).encode()).hexdigest()[:24]
            fingerprint=[item['size'],item['sha1'],item['pickcode'],item['mtime']]
            prior=previous.get(relative)
            replaced=current.get(relative)
            old=replaced or prior
            present=await safe_exists(self.files,path,exists)
            skipped=present is None
            needs=False
            if (present and trust and old and old.get('id')==item['id'] and old.get('path')==path
                    and old.get('fingerprint')==fingerprint and old.get('url_hash')):
                record=old
                if not fast:
                    raw=await protected_read(self.files,path)
                    skipped=not strm_is_ours(raw,fid,b'',old,path)
            elif not skipped:
                if not present and not dry_run and dir_known_absent(path) and os.path.dirname(path) not in self._dirs:
                    d=os.path.dirname(path)
                    try:
                        url,_=await asyncio.gather(sign('/play/'+fid),self.files.makedirs(d))
                        self._dirs.add(d);remember(os.path.join(d,'.'))
                    except Exception as e:
                        if is_name_too_long(e):
                            side_stats['too_long_strm']+=1
                            p=item.get('parent_cid')
                            if p is not None:
                                dir_pending[p]=dir_pending.get(p,0)-1
                                if dir_pending.get(p,0)<=0:await mark_done(p)
                            return
                        raise
                else:
                    url=await sign('/play/'+fid)
                if link_format=='pick_code_name':url+='?/'+quote(item['name'],safe='')
                expected=(url+'\n').encode()
                record={'id':item['id'],'path':path,'url_hash':hashlib.sha256(expected).hexdigest(),'fingerprint':fingerprint,'sidecars':{}}
                same=core(old)==core(record)
                if present and not (fast and same):
                    raw=await protected_read(self.files,path)
                    if not strm_is_ours(raw,fid,expected,old,path):skipped=True
                    elif exist_policy=='skip' and raw!=expected:skipped=True
                needs=not skipped and (not same or not present)
            if needs and not dry_run and (present or not defer_new_strms or len(deferred_new_strms)>=200):
                await self.mark_scan_pending(key)
                try:
                    if await atomic_write(self.files,path,expected,self._dirs,prior_hash=old['url_hash'] if present else None):
                        remember(path);changed.append(path)
                    else:skipped=True
                except Exception as e:
                    if not is_name_too_long(e):raise
                    side_stats['too_long_strm']+=1;skipped=True
            if skipped:
                # 2.7.0: a file that is not ours (or was hand-edited) is left
                # alone and reported -- it no longer aborts the whole library.
                foreign.append(relative)
                await self.report(skipped=self.status.get('skipped',0)+1)
                if old is not None:current[relative]=old
            elif needs and not dry_run and not present and defer_new_strms and len(deferred_new_strms)<200:
                deferred_new_strms[relative]=(path,expected,record,prior,old,source)
            else:
                if needs and not dry_run:
                    if replaced is not None and replaced['id']!=item['id']:
                        self.play_index.drop(hashlib.sha256((scope_key(mapping)+':'+replaced['id']).encode()).hexdigest()[:24])
                    self.play_index.put(fid,{'pickcode':item['pickcode'],'name':item['name'][:120]})
                    if self.play_index.due():await self.play_index.flush()
                current[relative]=record
                if core(record)!=core(prior):dirty_rels.add(relative)
                deferred_sidecars[relative]=(record,old,source)
                field='written' if needs else 'unchanged'
                await self.report(**{field:self.status[field]+1})
                await maybe_save_progress()
            p=item.get('parent_cid')
            if p is not None:
                dir_pending[p]=dir_pending.get(p,0)-1
                if dir_pending.get(p,0)<=0:await mark_done(p)
            now=time.monotonic()
            if now-self._last_logged>=self.PROGRESS_LOG_SECONDS:
                self._last_logged=now
                try:
                    await log_event(self.store,'info','同步','进度：已处理 %d 个文件（写入 %d · 未变化 %d），当前 %s'%(
                        self.status.get('written',0)+self.status.get('unchanged',0),self.status.get('written',0),self.status.get('unchanged',0),relative))
                except Exception:pass

        # Walk/scan (network, paced by the API interval) and the STRM writers
        # (host IPC) are concurrent tasks joined by a bounded queue.
        # No deletions this run when the listing is not complete: 115's count
        # moved / a directory lookup failed during a fast listing, or (2.8.3)
        # a resumed legacy walk skipped checkpointed subtrees.
        inexact=bool(resume_skip)
        def wanted_name(name):
            suffix=PurePosixPath(name).suffix.lower()
            return suffix in exts or (sidecar_enabled and suffix in SIDECAR)
        queues=[asyncio.Queue(maxsize=self.SHARD_QUEUE) for _ in range(self.WRITERS)]
        sentinel=object();failure=[];producer_done=asyncio.Event()
        async def enqueue(it,rel,src):
            await queues[zlib.crc32(rel.encode('utf-8'))%len(queues)].put((it,rel,src))
        # ---- 2.7.5 sidecars (images / NFO / subtitles) -------------------
        # Rule: every sidecar-type file in a folder that holds a video, in any
        # folder above one (show / season / collection level), or in an
        # extrafanart / extrathumbs folder of such a folder. Files are
        # downloaded WHILE the scan runs (links batch-signed ~100 per 115
        # request) and tracked as standalone manifest records SIDE+<path>,
        # so a stopped run keeps them too.
        legacy_hash={};legacy_cloud={}
        for rel_,rec_ in previous.items():
            if rel_.startswith(SIDE) or not isinstance(rec_,dict):continue
            for r,h in (rec_.get('sidecars') or {}).items():legacy_hash.setdefault(r,h)
            for r,c in (rec_.get('cloud') or {}).items():
                if isinstance(c,dict):legacy_cloud.setdefault(r,c)
        qualified=set();held={};side_queue=asyncio.Queue();side_routed=set()
        def side_anchor(path):
            d=PurePosixPath(path).parent
            return str(d.parent) if d.name.lower() in EXTRA_DIRS else str(d)
        def route_sidecar(item):
            if item['id'] in side_routed:return
            anchor=side_anchor(item['path'])
            if anchor in qualified:side_routed.add(item['id']);side_queue.put_nowait(item)
            else:held.setdefault(anchor,[]).append(item)
        def qualify(d):
            p=PurePosixPath(d)
            for x in (p,*p.parents):
                k=str(x)
                if k in qualified:break
                qualified.add(k)
                for item in held.pop(k,[]):
                    if item['id'] not in side_routed:side_routed.add(item['id']);side_queue.put_nowait(item)
        side_stats={'skipped_user':0,'failed':0,'too_long':0,'too_long_strm':0}
        async def sync_side(item):
            if self.cancelled:raise asyncio.CancelledError()
            try:rel=safe_relative(item['path']).as_posix()
            except DriveError:return
            target=os.path.join(base,*PurePosixPath(rel).parts)
            k=SIDE+rel
            prev=previous.get(k) if isinstance(previous.get(k),dict) else {}
            prev_hash=prev.get('hash') or legacy_hash.get(rel)
            prev_cloud=prev.get('cloud') or legacy_cloud.get(rel)
            cloud={'sha1':item['sha1'],'size':item['size'],'mtime':item['mtime']}
            same_cloud=bool(item['sha1']) and isinstance(prev_cloud,dict) and prev_cloud.get('sha1')==item['sha1']
            present=await safe_exists(self.files,target,exists)
            if prev:current[k]=prev  # retain the original proof on errors or edits
            if present is None:
                side_stats['failed']+=1;return
            def keep(h):
                rec={'kind':'side','path':target,'hash':h,'cloud':cloud}
                old=previous.get(k)
                if rec==old:current[k]=old  # share the object: half the memory
                else:current[k]=rec;dirty_rels.add(k)
            if present and trust and prev_hash and same_cloud:
                keep(prev_hash);return  # trusted: no read, no download
            existing=None
            if present:
                raw=await protected_read(self.files,target,SIDECAR_MAX)
                if raw is None:
                    side_stats['failed']+=1;return
                existing=hashlib.sha256(raw).hexdigest()
                if existing!=prev_hash:
                    side_stats['skipped_user']+=1;return  # not ours: never touch
                if same_cloud:keep(existing);return
            try:data=await self.fetch_cloud_sidecar(item['pickcode'])
            except asyncio.CancelledError:raise
            except Exception:
                side_stats['failed']+=1;return  # transient: retried next run
            digest=hashlib.sha256(data).hexdigest()
            if existing!=digest:
                if not dry_run:
                    await self.mark_scan_pending(key)
                    try:
                        if not await atomic_write(self.files,target,data,self._dirs,prior_hash=existing):
                            side_stats['skipped_user']+=1;return
                        remember(target)
                    except Exception as e:
                        if is_name_too_long(e):
                            side_stats['too_long']+=1;return
                        raise
                await self.report(sidecars=self.status.get('sidecars',0)+1)
            keep(digest)
            await maybe_save_progress()
        async def side_worker():
            prime=getattr(self.drive,'prime_links',None)
            gate=asyncio.Semaphore(8)  # gentle on the CDN
            async def one(it):
                async with gate:await sync_side(it)
            done_=False
            while not done_:
                try:first=await asyncio.wait_for(side_queue.get(),timeout=0.5)
                except asyncio.TimeoutError:
                    if producer_done.is_set() and side_queue.empty():break
                    continue
                if first is sentinel:break
                batch=[first]
                while len(batch)<100 and not side_queue.empty():
                    x=side_queue.get_nowait()
                    if x is sentinel:done_=True;break
                    batch.append(x)
                if prime is not None:
                    wanted=[]
                    for it in batch:
                        try:rel=safe_relative(it['path']).as_posix()
                        except DriveError:continue
                        pc=(previous.get(SIDE+rel) or {}).get('cloud') or legacy_cloud.get(rel)
                        if not (isinstance(pc,dict) and it['sha1'] and pc.get('sha1')==it['sha1']):wanted.append(it['pickcode'])
                    if wanted:
                        try:await prime(wanted,lambda:self.cancelled)
                        except asyncio.CancelledError:raise
                        except Exception:pass  # per-file signing still works
                for r in await asyncio.gather(*(one(it) for it in batch),return_exceptions=True):
                    if isinstance(r,BaseException):raise r
        # -------------------------------------------------------------------

        async def produce():
            nonlocal entries,fast_walk,inexact
            dir_buf={};streaming=False
            deferred_losers={}
            seen_base=self.status.get('seen',0)
            async def events():
                nonlocal fast_walk
                if use_scan:
                    started=False
                    try:
                        async for item in self.drive.scan(mapping.cid,lambda:self.cancelled,bad_sink=bad_entries,keep=wanted_name):
                            if 'path' in item or item.get('__end_dir__'):started=True
                            yield item
                        return
                    except DriveError as e:
                        if started or isinstance(e,(ThrottleError,LimitError)) or '990001' in str(e) or '已等待重试' in str(e):raise
                        # The flat listing itself was refused before anything
                        # was produced: fall back to the legacy walk once.
                        fast_walk=False
                        try:await log_event(self.store,'warn','同步','快速扫描不可用，本次改用逐目录扫描')
                        except Exception:pass
                async for item in self.drive.walk(mapping.cid,lambda:self.cancelled,bad_sink=bad_entries,skip_dirs=resume_skip):
                    yield item
            try:
                async for item in events():
                    if item.get('__mode__'):
                        streaming=item['__mode__']=='stream'
                        fast_walk=item['__mode__'] in ('fast','stream');continue
                    if item.get('__inexact__'):
                        inexact=True;continue
                    if item.get('__listing_done__'):continue
                    if '__progress__' in item:
                        await self.report(seen=seen_base+item['__progress__']);continue
                    if failure:raise failure[0]  # a writer already failed: stop listing
                    if item.get('__end_dir__'):
                        cid=item['cid'];parent=item.get('parent_cid')
                        parent_of[cid]=parent
                        if parent:dir_pending[parent]=dir_pending.get(parent,0)+1
                        # Settle same-name conflicts for this directory BEFORE any
                        # enqueue (first a pure decision, then enqueue winners).
                        buf=dir_buf.pop(cid,[])
                        local={}
                        for it,rel,src in buf:
                            cur=local.get(rel)
                            if cur is None:local[rel]=(it,src);continue
                            cit,_=cur
                            if cit['id']==it['id'] and cit['pickcode']==it['pickcode']:continue
                            if conflict_rank(it)>conflict_rank(cit):
                                conflicts.setdefault(rel,[]).append(cit)
                                local[rel]=(it,src)
                            else:conflicts.setdefault(rel,[]).append(it)
                        for rel,(it,src) in local.items():
                            winners[rel]=it
                            dir_pending[cid]=dir_pending.get(cid,0)+1
                            await enqueue(it,rel,src)
                        if dir_pending.get(cid,0)<=0:await mark_done(cid)
                        continue
                    entries+=1
                    if not fast_walk and entries%25==0:await self.report(seen=self.status['seen']+25)
                    suffix=PurePosixPath(item['path']).suffix.lower()
                    if suffix not in exts:
                        if sidecar_enabled and suffix in SIDECAR and item['pickcode'] and 0<item['size']<=SIDECAR_MAX:
                            route_sidecar(item)
                        continue
                    if min_bytes and item['size']<min_bytes:continue
                    if not item['pickcode']:
                        bad_entries.append({'index':0,'reason':'视频缺少提取码','dir':str(PurePosixPath(item['path']).parent),'detail':'n=%r fid=%s'%(item['name'][:60],item['id'])})
                        continue
                    if sidecar_enabled:qualify(str(PurePosixPath(item['path']).parent))
                    source=safe_relative(item['path'])
                    relative=(source.as_posix()+'.strm') if keep_suffix else source.with_suffix('.strm').as_posix()
                    if not streaming:
                        dir_buf.setdefault(item['parent_cid'],[]).append((item,relative,source));continue
                    # 2.7.2 streaming: settle per output path as candidates
                    # arrive and hand the winner to its writer immediately. A
                    # later, bigger same-name candidate is enqueued to the SAME
                    # writer and overwrites; the final winner is the same total
                    # order (conflict_rank) as the per-directory settlement.
                    cur=winners.get(relative)
                    if cur is not None:
                        if cur['id']==item['id'] and cur['pickcode']==item['pickcode']:continue
                        if conflict_rank(item)<=conflict_rank(cur):
                            conflicts.setdefault(relative,[]).append(item);continue
                        conflicts.setdefault(relative,[]).append(cur)
                    else:
                        # Avoid mid-run overwrite flip-flop when a smaller same-name
                        # video streams before the larger winner already in manifest.
                        prior_rec=previous.get(relative)
                        prior_rk=prior_conflict_rank(prior_rec)
                        if (prior_rk is not None and prior_rec.get('id')!=item['id']
                                and conflict_rank(item)<prior_rk):
                            prev_def=deferred_losers.get(relative)
                            if prev_def is None:
                                deferred_losers[relative]=(item,source)
                            else:
                                pit,_=prev_def
                                if pit['id']==item['id'] and pit['pickcode']==item['pickcode']:continue
                                if conflict_rank(item)>conflict_rank(pit):
                                    conflicts.setdefault(relative,[]).append(pit)
                                    deferred_losers[relative]=(item,source)
                                else:
                                    conflicts.setdefault(relative,[]).append(item)
                            continue
                    old_def=deferred_losers.pop(relative,None)
                    if old_def is not None:
                        pit,_=old_def
                        if not (pit['id']==item['id'] and pit['pickcode']==item['pickcode']):
                            if conflict_rank(item)>=conflict_rank(pit):
                                conflicts.setdefault(relative,[]).append(pit)
                            else:
                                conflicts.setdefault(relative,[]).append(item)
                                item,source=pit,_
                    winners[relative]=item
                    await enqueue(item,relative,source)
                for rel,(it,src) in list(deferred_losers.items()):
                    if rel in winners:continue
                    winners[rel]=it
                    await enqueue(it,rel,src)
            except asyncio.CancelledError:
                failure.append(asyncio.CancelledError());raise
            except BaseException as e:
                failure.append(e)
            finally:
                producer_done.set()
                for q in queues:
                    try:q.put_nowait(sentinel)
                    except asyncio.QueueFull:pass
                side_queue.put_nowait(sentinel)

        async def consume(q):
            while True:
                try:
                    msg=await asyncio.wait_for(q.get(),timeout=0.5)
                except asyncio.CancelledError:raise
                except asyncio.TimeoutError:
                    if producer_done.is_set() and q.empty():break
                    continue
                if msg is sentinel:break
                try:await apply(*msg)
                except asyncio.CancelledError:raise
                except BaseException as e:failure.append(e);raise

        async def keep_progress(reason):
            # Stop / failure: persist everything written so far (bounded -- on
            # plugin shutdown the host may stop answering).
            try:
                n=await asyncio.wait_for(save_progress(),60)
                if progress['saved']:
                    await asyncio.wait_for(log_event(self.store,'info','同步','%s：已保存进度（本轮共记录 %d 个已完成文件），下次同步会直接跳过它们，不必从头再来'%(reason,progress['saved'])),5)
                return n
            except BaseException:return 0
        producer=asyncio.create_task(produce())
        consumers=[asyncio.create_task(consume(q)) for q in queues]
        async def side_task():
            try:await side_worker()
            except asyncio.CancelledError:raise
            except BaseException as e:failure.append(e);raise
        all_tasks={producer,asyncio.create_task(side_task())}|set(consumers)
        try:
            try:
                finished,alive=await asyncio.wait(all_tasks,return_when=asyncio.FIRST_COMPLETED)
                while True:
                    if any(t.cancelled() for t in finished):raise asyncio.CancelledError()
                    if not alive or failure:break
                    finished,alive=await asyncio.wait(alive,return_when=asyncio.FIRST_COMPLETED)
                if alive:await asyncio.wait(alive,timeout=10)  # grace: let the peer notice
            finally:
                for task in all_tasks:
                    if not task.done():task.cancel()
                await asyncio.gather(*all_tasks,return_exceptions=True)
        except asyncio.CancelledError:
            await keep_progress('同步已停止');raise
        errors=[t.exception() for t in all_tasks if t.done() and not t.cancelled() and t.exception() is not None]
        # Persist whatever directories finished BEFORE re-raising (legacy walk).
        if not dry_run and done and not fast_walk and (failure or errors):
            await best_effort(self.save_checkpoint(ckpt_key,done))
        if failure or errors:
            first=failure[0] if failure else errors[0]
            await keep_progress('同步已停止' if isinstance(first,asyncio.CancelledError) else '同步中断')
            raise first
        if deferred_new_strms and not dry_run:
            for relative,(path,expected,record,prior,old,source) in deferred_new_strms.items():
                if self.cancelled:raise asyncio.CancelledError()
                await self.mark_scan_pending(key)
                try:
                    if not await atomic_write(self.files,path,expected,self._dirs):
                        if old is not None:current[relative]=old
                        await self.report(skipped=self.status.get('skipped',0)+1)
                        continue
                    fid=hashlib.sha256((scope_key(mapping)+':'+record['id']).encode()).hexdigest()[:24]
                    self.play_index.put(fid,{'pickcode':record['fingerprint'][2],'name':source.name[:120]})
                    remember(path);changed.append(path)
                except Exception as e:
                    if is_name_too_long(e):
                        side_stats['too_long_strm']+=1;continue
                    raise
                current[relative]=record
                if core(record)!=core(prior):dirty_rels.add(relative)
                deferred_sidecars[relative]=(record,old,source)
                await self.report(written=self.status['written']+1)
            await maybe_save_progress()
        if fast_walk:await self.report(flush=True,seen=self.status['seen'])
        else:await self.report(flush=True,seen=self.status['seen']+entries%25)
        if bad_entries:
            await self.report(skipped=self.status.get('skipped',0)+len(bad_entries))
            try:
                for entry in bad_entries[:10]:
                    await log_event(self.store,'warn','同步','已跳过网盘异常条目（位于 %s）：%s；条目：%s。该条目不会生成 STRM，其余文件不受影响；建议到 115 网盘检查或重命名此条目'%(
                        entry.get('dir','/'),entry.get('reason',''),entry.get('detail','')))
                if len(bad_entries)>10:
                    await log_event(self.store,'warn','同步','另有 %d 个异常条目已跳过（均已计数，见同步统计）'%(len(bad_entries)-10))
            except Exception:pass
        if foreign:
            try:
                await log_event(self.store,'warn','同步','%d 个 STRM 不属于插件或已被手工修改，未覆盖（其余文件照常同步）：%s%s'%(
                    len(foreign),'、'.join(foreign[:5]),' 等' if len(foreign)>5 else ''))
            except Exception:pass
        conflict_detail=[]
        if conflicts:
            await self.report(conflicts=len(conflicts))
            try:
                for relative,losers in conflicts.items():
                    winner=winners[relative]
                    conflict_detail.append(relative+'：保留 '+winner['path']+'（'+human_size(winner['size'])+'），跳过 '
                        +'、'.join(l['path']+'（'+human_size(l['size'])+'）' for l in losers))
                # 2.7.7: no per-conflict run-log lines (they flooded the
                # 100-entry log on big libraries); the count shows in the sync
                # result and the first 10 details stay in the sync history.
            except Exception:pass
            conflict_detail=conflict_detail[:10]
        if side_stats['skipped_user']:
            try:await log_event(self.store,'info','同步','%d 个本地已有的图片/NFO/字幕不是插件下载的（或已被修改），保持不动'%side_stats['skipped_user'])
            except Exception:pass
        if side_stats['failed']:
            try:await log_event(self.store,'warn','同步','%d 个图片/NFO/字幕下载失败（115 CDN 超时或拒绝），已跳过，下次同步自动重试；STRM 不受影响'%side_stats['failed'])
            except Exception:pass
        if side_stats['too_long']:
            await self.report(skipped=self.status.get('skipped',0)+side_stats['too_long'])
            try:await log_event(self.store,'warn','同步','%d 个图片/NFO/字幕因文件名超过系统 255 字节上限（Errno 36）已跳过，其余文件照常同步'%side_stats['too_long'])
            except Exception:pass
        if side_stats['too_long_strm']:
            await self.report(skipped=self.status.get('skipped',0)+side_stats['too_long_strm'])
            try:await log_event(self.store,'warn','同步','%d 个 STRM 因文件名超过系统 255 字节上限（Errno 36）已跳过，其余文件照常同步'%side_stats['too_long_strm'])
            except Exception:pass
        async def remove_verified(path,digest,limit):
            # Preserve old ownership on transient failures. A missing file has
            # already reached the requested state and needs no further work.
            if not path.startswith(base+os.sep) or os.path.normpath(path)!=path:return False
            present=await safe_exists(self.files,path)
            if present is False:return True
            if present is None:return False
            raw=await protected_read(self.files,path,limit)
            if raw is None or hashlib.sha256(raw).hexdigest()!=digest:return False
            if not dry_run:
                await self.mark_scan_pending(key)
                await self.files.remove(path)
            await self.report(deleted=self.status['deleted']+1)
            return True

        for relative,old in previous.items():
            if relative in current:continue
            if not self.cfg.cleanup_missing or inexact:
                current[relative]=old;continue
            if relative.startswith(SIDE):
                if not sidecar_enabled or not await remove_verified(old.get('path',''),old.get('hash'),SIDECAR_MAX):
                    current[relative]=old
                continue
            if not await remove_verified(old.get('path',''),old.get('url_hash'),65536):
                current[relative]=old;continue
            for rel,sh in (old.get('sidecars') or {}).items():
                if SIDE+rel in current:continue
                try:side_path=os.path.join(base,*safe_relative(rel).parts)
                except DriveError:continue
                if not await remove_verified(side_path,sh,SIDECAR_MAX):
                    current[SIDE+rel]={'kind':'side','path':side_path,'hash':sh}
        if not dry_run:
            # Play records must be durable before the manifest says "done".
            await self.play_index.flush()
            # 2.7.0: an unchanged library no longer rewrites (and deletes) every
            # manifest chunk on every run.
            if current!=previous or not previous:await self.save_manifest(key,current)
            # 2.8.3: the checkpoint only resumes an interrupted run; a completed
            # run drops it so the next full sync walks every directory again.
            await self.clear_checkpoint(ckpt_key)
            await store_set_retry(self.store,meta_key,{'clean':True,'url_sig':url_sig,'at':int(time.time())})
            # 2.7.13: incremental syncs ask MovieClaw to rescan the mapping when
            # they changed something (or a previous incremental's request
            # failed); full syncs never do. A refused/failed request is not a
            # sync failure: retry once, log the host's reason, keep the flag so
            # the next incremental resends it, and continue.
            if mode=='incremental' and await self.store.get(key+':scan-pending',default=False):
                scan_error=None
                for attempt in range(2):
                    try:
                        await asyncio.wait_for(self.ops.call('library.scan.start',
                            {'library_id':mapping.library_id,'body':{'paths':[base]}}),getattr(self,'scan_rpc_timeout',120))
                        scan_error=None;break
                    except asyncio.TimeoutError:
                        scan_error='宿主响应超时（媒体库可能正忙）';break
                    except asyncio.CancelledError:raise
                    except Exception as e:
                        scan_error='宿主拒绝扫描请求'
                        if attempt==0:await asyncio.sleep(getattr(self,'scan_retry_delay',5))
                if scan_error is None:
                    await self.store.delete(key+':scan-pending')
                    getattr(self,'_pending_marked',set()).discard(key)
                    await self.report(scan_pending=False)
                else:
                    await self.report(scan_pending=True)
                    try:
                        await log_event(self.store,'warn','同步','增量同步已完成，但通知 MovieClaw 扫描媒体库失败（%s）。下次增量同步会自动重发；也可以在 MovieClaw 里手动扫描：%s'%(scan_error,base))
                    except Exception:pass
        await self.report(flush=True,mappings=self.status.get('mappings',[])+[{
            'name':(str(getattr(mapping,'subdirectory','') or '?')+'（CID '+str(mapping.cid)+'）'),
            **{k:self.status.get(k,0)-before[k] for k in counters},
            'conflict_detail':conflict_detail}])

    async def _scan_scoped(self, args):
        return await start_targeted_scan(self.ops, args, self._scan_retry_delay,
                                         getattr(self, 'scan_rpc_timeout', 60))

    async def run_scoped(self,scoped_targets,dry_run=False):
        """CMS-style event-driven delta sync for specific changed subfolders only.

        Avoids traversing an 87k-file cloud root when 115 life events identify
        the exact changed subdirectory(ies). Existing .strm files outside these
        subfolders are NEVER touched or deleted.
        """
        if self.lock.locked():raise DriveError('已有同步正在运行')
        async with self.lock:
            self.cancelled=False;self.sidecar_hashes={};self._dirs=set();self._tails={};self._flushed=0.;self._last_logged=time.monotonic();self._pending_marked=set();self._run_mode='scoped'
            self.drive.throttle_stats={'waits':0,'waited':0.,'last':''}
            started=time.monotonic()
            async def finish(**values):
                values['elapsed']=round(time.monotonic()-started,1)
                await self.report(flush=True,**values)
            await self.report(flush=True,state='running',mode='scoped',scan_failures=0,dry_run=dry_run,running_at=int(time.time()),seen=0,written=0,unchanged=0,deleted=0,sidecars=0,conflicts=0,skipped=0,mappings=[],error='',scan_pending=False,throttle_until=0,throttle_wait=0,throttle_count=0,throttle_limit=0,throttle_reason='')
            try:
                for mapping,target_cid,rel_prefix in scoped_targets:
                    await self.sync_scoped_dir(mapping,target_cid,rel_prefix,dry_run=dry_run)
                await finish(state='completed')
            except asyncio.CancelledError:
                try:await asyncio.wait_for(self.play_index.flush(),30)
                except BaseException:pass
                await best_effort(finish(state='cancelled'));raise
            except Exception as e:
                try:await asyncio.wait_for(self.play_index.flush(),30)
                except Exception:pass
                message='事件局部同步失败，请检查目录、登录及网络'
                await finish(state='failed',error=message)
                raise
            return dict(self.status)

    async def sync_scoped_dir(self,mapping,target_cid,rel_prefix,dry_run=False):
        """Walk only one changed subfolder under mapping and incrementally append STRMs."""
        counters=('seen','written','unchanged','sidecars','deleted','conflicts','skipped')
        before={k:self.status.get(k,0) for k in counters}
        library=await self.ops.call('library.get',{'library_id':mapping.library_id})
        root=library.get('primary_root')
        if not root or not os.path.isabs(root):raise DriveError('媒体库没有有效的本地主根目录')
        base=os.path.join(root,*safe_relative(mapping.subdirectory).parts)
        prefix=str(rel_prefix or '').strip('/')
        if prefix:
            safe_relative(prefix)
        key='manifest:'+scope_key(mapping)
        previous=await self.load_manifest(key)
        if not isinstance(previous,dict):previous={}
        exts=video_exts(self.cfg)
        min_bytes=max(0,getattr(self.cfg,'min_video_mb',0) or 0)*1024*1024
        keep_suffix=bool(getattr(self.cfg,'strm_keep_suffix',False))
        link_format=getattr(self.cfg,'strm_link_format','pick_code')
        exist_policy=getattr(self.cfg,'strm_exist_policy','overwrite')
        sidecar_enabled=bool(getattr(self.cfg,'sidecar_sync',False))
        base_override=(getattr(self.cfg,'strm_base_url','') or '').strip()

        async def sign(path):
            try:signed=await self.routes.sign(self.ctx,path,absolute=not base_override)
            except ValueError:
                raise DriveError('MovieClaw 未配置外部访问地址（设置 → 应用），无法签发完整播放地址') from None
            return rebase_url(signed,base_override)

        winners={};conflicts={};sidecars=[];seen_local=0
        async for item in self.drive.walk(str(target_cid),lambda:self.cancelled):
            if self.cancelled:raise asyncio.CancelledError()
            if item.get('__end_dir__') or item.get('__mode__') or item.get('__inexact__') or item.get('__listing_done__') or '__progress__' in item:
                continue
            raw_p=str(item.get('path') or '').strip('/')
            if not raw_p:continue
            full_rel=f'{prefix}/{raw_p}' if prefix else raw_p
            seen_local+=1
            suffix=PurePosixPath(full_rel).suffix.lower()
            if suffix not in exts:
                if sidecar_enabled and suffix in SIDECAR and item.get('pickcode') and 0<int(item.get('size') or 0)<=SIDECAR_MAX:
                    sidecars.append((item,full_rel))
                continue
            if min_bytes and int(item.get('size') or 0)<min_bytes:continue
            if not item.get('pickcode'):continue
            source=safe_relative(full_rel)
            relative=(source.as_posix()+'.strm') if keep_suffix else source.with_suffix('.strm').as_posix()
            cur=winners.get(relative)
            if cur is not None:
                if cur[0]['id']==item['id'] and cur[0]['pickcode']==item['pickcode']:continue
                if conflict_rank(item)<=conflict_rank(cur[0]):
                    conflicts.setdefault(relative,[]).append(item);continue
                conflicts.setdefault(relative,[]).append(cur[0])
            winners[relative]=(item,source)

        await self.report(seen=self.status.get('seen',0)+seen_local)
        delta={};written_dirs=set()
        # Download sidecars (images/NFO/subtitles) BEFORE writing new STRM files
        # so MovieClaw realtime_watch sees complete posters & NFO on first scan.
        if sidecar_enabled and winners and sidecars and not dry_run:
            video_dirs={str(PurePosixPath(rel).parent) for rel in winners}
            to_fetch=[]
            for item,full_rel in sidecars:
                parent_rel=str(PurePosixPath(full_rel).parent)
                anchor=str(PurePosixPath(parent_rel).parent) if PurePosixPath(parent_rel).name.lower() in EXTRA_DIRS else parent_rel
                if anchor not in video_dirs and not any(vd==anchor or vd.startswith(anchor+'/') for vd in video_dirs):
                    continue
                s_key=SIDE+full_rel
                prior_s=previous.get(s_key)
                sp=os.path.join(base,*safe_relative(full_rel).parts)
                present=await safe_exists(self.files,sp)
                if present is None:
                    await self.report(skipped=self.status.get('skipped',0)+1);continue
                prior_hash=None
                if present:
                    if not isinstance(prior_s,dict) or prior_s.get('path')!=sp:
                        await self.report(skipped=self.status.get('skipped',0)+1);continue
                    if item.get('sha1') and (prior_s.get('cloud') or {}).get('sha1')==item['sha1']:continue
                    raw=await protected_read(self.files,sp,SIDECAR_MAX)
                    prior_hash=prior_s.get('hash')
                    if raw is None or hashlib.sha256(raw).hexdigest()!=prior_hash:
                        await self.report(skipped=self.status.get('skipped',0)+1);continue
                to_fetch.append((item,full_rel,s_key,sp,prior_hash))
            prime=getattr(self.drive,'prime_links',None)
            if prime is not None and to_fetch:
                try:await prime([it['pickcode'] for it,_,_,_,_ in to_fetch if it.get('pickcode')],lambda:self.cancelled)
                except asyncio.CancelledError:raise
                except Exception:pass
            for item,full_rel,s_key,sp,prior_hash in to_fetch:
                if self.cancelled:raise asyncio.CancelledError()
                try:
                    data=await self.fetch_cloud_sidecar(item['pickcode'])
                    if data is None or len(data)>SIDECAR_MAX:continue
                    if not await atomic_write(self.files,sp,data,self._dirs,prior_hash=prior_hash):
                        await self.report(skipped=self.status.get('skipped',0)+1);continue
                    delta[s_key]={'kind':'side','path':sp,'hash':hashlib.sha256(data).hexdigest(),
                                  'cloud':{'sha1':item.get('sha1',''),'size':item.get('size',0),'mtime':item.get('mtime',0)}}
                    await self.report(sidecars=self.status.get('sidecars',0)+1)
                    written_dirs.add(os.path.dirname(sp))
                except Exception as e:
                    if is_name_too_long(e):
                        await self.report(skipped=self.status.get('skipped',0)+1)
                    continue

        for relative,(item,source) in winners.items():
            if self.cancelled:raise asyncio.CancelledError()
            path=os.path.join(base,*safe_relative(relative).parts)
            fid=hashlib.sha256((scope_key(mapping)+':'+item['id']).encode()).hexdigest()[:24]
            fingerprint=[item['size'],item['sha1'],item['pickcode'],item['mtime']]
            prior=previous.get(relative)
            present=await safe_exists(self.files,path)
            if present is None:
                await self.report(skipped=self.status.get('skipped',0)+1);continue
            if (present and prior and prior.get('id')==item['id'] and prior.get('path')==path
                    and prior.get('fingerprint')==fingerprint and prior.get('url_hash')):
                await self.report(unchanged=self.status.get('unchanged',0)+1)
                continue
            url=await sign('/play/'+fid)
            if link_format=='pick_code_name':url+='?/'+quote(item['name'],safe='')
            expected=(url+'\n').encode()
            record={'id':item['id'],'path':path,'url_hash':hashlib.sha256(expected).hexdigest(),'fingerprint':fingerprint,'sidecars':(prior or {}).get('sidecars',{})}
            if present:
                raw=await protected_read(self.files,path)
                if not strm_is_ours(raw,fid,expected,prior,path) or (exist_policy=='skip' and raw!=expected):
                    await self.report(skipped=self.status.get('skipped',0)+1);continue
            needs=not present or raw!=expected
            if not dry_run:
                if needs:
                    try:
                        if not await atomic_write(self.files,path,expected,self._dirs,prior_hash=prior['url_hash'] if present else None):
                            await self.report(skipped=self.status.get('skipped',0)+1);continue
                        written_dirs.add(os.path.dirname(path))
                    except Exception as e:
                        if is_name_too_long(e):
                            await self.report(skipped=self.status.get('skipped',0)+1);continue
                        raise
                self.play_index.put(fid,{'pickcode':item['pickcode'],'name':item['name'][:120]})
            delta[relative]=record
            field='written' if needs else 'unchanged'
            await self.report(**{field:self.status.get(field,0)+1})

        if conflicts:
            await self.report(conflicts=self.status.get('conflicts',0)+len(conflicts))

        if not dry_run:
            await self.play_index.flush()
            if delta:
                await self.append_manifest(key,delta)
            if written_dirs:
                scan_path=os.path.join(base,*safe_relative(prefix).parts) if prefix else base
                args = {'library_id': mapping.library_id, 'body': {'paths': [scan_path]}}
                if not await self._scan_scoped(args):
                    await self.report(scan_failures=self.status.get('scan_failures', 0) + 1)
                    await log_event(self.store, 'warn', '同步', '事件局部同步已写入 STRM，但定向通知 MovieClaw 扫描失败')
        await self.report(flush=True,mappings=self.status.get('mappings',[])+[{
            'name':(str(getattr(mapping,'subdirectory','') or '?')+'/'+(prefix or '.')+'（事件局部）'),
            **{k:self.status.get(k,0)-before[k] for k in counters},
            'conflict_detail':[]}])

    def share_lock(self,fid):
        return self.share_locks.setdefault(fid,asyncio.Lock())

    async def _load_scan_roots(self):
        rows = await asyncio.wait_for(self.ops.call('library.list', {'scope': 'all'}), 30)
        if isinstance(rows, dict):
            rows = rows.get('items', [])
        roots = []
        for row in rows:
            for path in [row.get('primary_root'), *(row.get('root_paths') or [])]:
                if isinstance(path, str) and path.startswith('/') and '..' not in PurePosixPath(path).parts:
                    roots.append((PurePosixPath(path), row.get('id')))
        return roots

    async def _scan_share_dirs(self, directories, status):
        if not directories:
            return
        roots_cache = getattr(self, '_share_scan_roots_cache', None)
        if roots_cache is not None and 'roots' in roots_cache:
            roots = roots_cache['roots']
            if roots is None:
                status['scan_failures'] += len(directories)
                return
        else:
            try:
                roots = await self._load_scan_roots()
                if roots_cache is not None:
                    roots_cache['roots'] = roots
            except Exception:
                if roots_cache is not None:
                    roots_cache['roots'] = None
                status['scan_failures'] += len(directories)
                return
        for directory in sorted(directories):
            target = PurePosixPath(directory)
            root, lib = max(((r, i) for r, i in roots if target.is_relative_to(r)),
                            key=lambda pair: len(pair[0].parts), default=(None, None))
            if not lib or root == target or '..' in target.parts or target.anchor != '/':
                status['scan_failures'] += 1
                continue
            args = {'library_id': lib, 'body': {'paths': [str(target)]}}
            ok = await start_targeted_scan(self.ops, args, self._scan_retry_delay, 60)
            status['scan_triggered' if ok else 'scan_failures'] += 1

    async def run_share_sync(self,dry_run=False,target_name=''):
        if self.lock.locked():raise DriveError('已有同步正在运行')
        specs=[s for s in share_mapping_specs(self.cfg.share_mappings) if not target_name or s['name']==target_name]
        if not specs:raise DriveError('请先配置要同步的分享映射')
        async with self.lock:
            self.cancelled=False;self._dirs=set()
            now_ts=int(time.time())
            status={
                'state':'running','phase':'walking','dry_run':dry_run,'started_at':now_ts,
                'finished_at':0,'elapsed_sec':0,'mappings':[],
                'queue_total':len(specs),'queue_index':0,'current_mapping':'',
                'dirs_done':0,'dirs_total':0,'walk_seen':0,'walk_videos':0,'walk_sidecars':0,
                'write_done':0,'write_total':0,'current_path':'',
                'scan_triggered':0,'scan_failures':0,
            }
            self.share_status=status
            self._share_scan_roots_cache={}
            try:
                for idx,spec in enumerate(specs,1):
                    spec_started=int(time.time())
                    status.update(
                        queue_index=idx,current_mapping=spec['name'] or spec.get('strm_directory') or '',
                        phase='walking',dirs_done=0,dirs_total=1,walk_seen=0,walk_videos=0,
                        walk_sidecars=0,write_done=0,write_total=0,current_path='',
                    )
                    def _on_progress(**fields):
                        status.update(fields)
                        status['elapsed_sec']=max(0,int(time.time())-now_ts)
                    result=await self.sync_share_mapping(spec,dry_run,on_progress=_on_progress)
                    mapping_dirs=set()
                    if not dry_run:
                        if result.get('written_movie', result.get('written', 0)) > 0:
                            mapping_dirs.add(spec['strm_directory'])
                        if spec.get('tv_strm_directory') and result.get('written_tv', 0) > 0:
                            mapping_dirs.add(spec['tv_strm_directory'])
                    if mapping_dirs:
                        status['phase']='scanning'
                        await self._scan_share_dirs(mapping_dirs, status)
                    spec_finished=int(time.time())
                    if not dry_run:
                        await store_set_retry(self.store,'share-last-sync:'+share_scope_key(spec),
                                              dict(result,started_at=spec_started,finished_at=spec_finished,
                                                   elapsed_sec=max(0,spec_finished-spec_started)))
                    status['mappings'].append({'name':spec['name'],**result})
                    for key,value in result.items():status[key]=status.get(key,0)+value
                status['phase']='completed'
                status['state']='completed'
            except asyncio.CancelledError:
                status['phase']='cancelled'
                status['state']='cancelled';raise
            except Exception as exc:
                status['phase']='failed'
                status['state']='failed'
                status['error']='分享同步失败，请检查目录授权、登录及外部访问地址'
                raise DriveError(status['error']) from None
            finally:
                self._share_scan_roots_cache=None
                fin=int(time.time())
                status['finished_at']=fin
                status['elapsed_sec']=max(0,fin-now_ts)
                if not dry_run:
                    await self.play_index.flush()
                    await store_set_retry(self.store,'share-sync-status',status)
            return status

    async def sync_share_mapping(self,spec,dry_run=False,on_progress=None):
        cfg=self.cfg;sk=share_scope_key(spec);key='share-manifest:'+sk
        previous=await self.load_manifest(key);current=dict(previous)
        stats=dict(seen=0,written=0,written_movie=0,written_tv=0,unchanged=0,sidecars=0,skipped=0,conflicts=0,scan_failed=0)
        videos={};sides={};folders=set();extensions=video_exts(cfg)
        tv_dir=str(spec.get('tv_strm_directory') or '').strip()
        video_roots={};folder_roots={};stem_roots={}
        source=(spec['share_code'],spec['receive_code'])
        sidecar_mode=str(getattr(cfg,'share_sidecar_mode','subtitles') or 'subtitles')
        allowed_sidecars=SIDECAR if sidecar_mode=='all' else (SHARE_SUBTITLE_EXTS if sidecar_mode=='subtitles' else frozenset())
        walk_state={'dirs_done':0,'dirs_total':1,'current_path':''}
        last_emit=[0.]
        def emit(force=False,**extra):
            if not on_progress:return
            now=time.monotonic()
            if not force and now-last_emit[0]<0.5:return
            last_emit[0]=now
            on_progress(
                dirs_done=walk_state['dirs_done'],
                dirs_total=walk_state['dirs_total'],
                current_path=walk_state['current_path'],
                walk_seen=stats['seen'],
                walk_videos=len(videos),
                walk_sidecars=len(sides),
                **extra,
            )
        def walk_progress(dirs_done,dirs_total,prefix):
            walk_state['dirs_done']=dirs_done
            walk_state['dirs_total']=max(dirs_total,dirs_done)
            walk_state['current_path']=str(prefix or '').rstrip('/')
            emit(force=True,phase='walking')
        walk_kwargs={'cancel':lambda:self.cancelled}
        try:
            if 'progress' in inspect.signature(self.drive.share_walk).parameters:
                walk_kwargs['progress']=walk_progress
        except (TypeError,ValueError):
            pass
        # Finish selection before any writes. A late duplicate must never replace
        # a larger winner or expose a new stream before its artwork is ready.
        async for item in self.drive.share_walk(*source,spec['share_cid'],**walk_kwargs):
            stats['seen']+=1
            if cfg.max_entries and stats['seen']>cfg.max_entries:raise LimitError('分享超过单次扫描最大条目数')
            if item['is_dir']:
                emit(phase='walking')
                continue
            try:rel=safe_relative(item['rel_path'])
            except (ValueError,DriveError):
                stats['skipped']+=1;continue
            ext=rel.suffix.lower()
            if ext in extensions and item['size']>=cfg.min_video_mb*1024**2:
                folders.update(rel.parents)
                target=str(rel)+'.strm' if cfg.strm_keep_suffix else str(rel.with_suffix('.strm'))
                dest_root=tv_dir if (tv_dir and is_share_tv_relpath(str(rel))) else spec['strm_directory']
                if target in videos:
                    stats['conflicts']+=1
                    item=max(item,videos[target],key=lambda i:(conflict_rank(i),i['file_id']))
                videos[target]=item
                video_roots[target]=dest_root
                stem_roots[(rel.parent,rel.stem.lower())]=dest_root
                folder_roots.setdefault(rel.parent,dest_root)
                if dest_root==tv_dir:folder_roots[rel.parent]=tv_dir
            elif ext in allowed_sidecars and 0<=item['size']<=SIDECAR_MAX:
                sides[rel]=item
            emit(phase='walking')

        async def sidecar(rel,item,path):
            prior=previous.get(rel,{})
            identity=[item['file_id'],item['size'],item.get('sha1','')]
            present=await safe_exists(self.files,path)
            if present is None:
                stats['skipped']+=1;return
            if present:
                raw=await protected_read(self.files,path,SIDECAR_MAX)
                if raw is None or hashlib.sha256(raw).hexdigest()!=prior.get('hash'):
                    stats['skipped']+=1;return
                if prior.get('identity')==identity:return
            if not dry_run:
                try:data=await self.drive.share_sidecar_bytes(*source,item['file_id'])
                except DriveError:
                    stats['skipped']+=1;return
                if not data or len(data)>SIDECAR_MAX:
                    stats['skipped']+=1;return
                if not await atomic_write(self.files,path,data,self._dirs,prior_hash=prior['hash'] if present else None):
                    stats['skipped']+=1;return
                current[rel]={'identity':identity,'hash':hashlib.sha256(data).hexdigest()}
            stats['sidecars']+=1

        async def video(rel,item,path):
            fid=hashlib.sha256(('share:'+sk+':'+item['file_id']).encode()).hexdigest()[:24]
            prior=previous.get(rel);base=cfg.strm_base_url
            url=rebase_url(await self.routes.sign(self.ctx,'/play/'+fid,absolute=not base),base)
            if cfg.strm_link_format=='pick_code_name':url+='?/'+quote(item['name'],safe='')
            expected=(url+'\n').encode()
            present=await safe_exists(self.files,path)
            raw=await protected_read(self.files,path) if present else None
            if present is None or (present and not strm_is_ours(raw,fid,expected,prior,path)):
                stats['skipped']+=1;return
            if raw!=expected:
                if present and cfg.strm_exist_policy=='skip':
                    stats['skipped']+=1;return
                if not dry_run and not await atomic_write(self.files,path,expected,self._dirs,prior_hash=prior['url_hash'] if present else None):
                    stats['skipped']+=1;return
                stats['written']+=1
                if tv_dir and video_roots.get(rel)==tv_dir:
                    stats['written_tv']+=1
                else:
                    stats['written_movie']+=1
            else:stats['unchanged']+=1
            if dry_run:return
            current[rel]={'path':path,'fid':fid,'url_hash':hashlib.sha256(expected).hexdigest()}
            async with self.share_lock(fid):
                old=await self.play_index.get(fid) or {}
                record=dict(source='share',share_code=source[0],receive_code=source[1],share_fid=item['file_id'],
                            receive_cid=cfg.share_receive_cid,pickcode='',received_fid='',received_at=0,
                            name=item['name'],size=item['size'],sha1=item.get('sha1',''),scope='share:'+sk)
                if old.get('share_fid')==item['file_id'] and old.get('pickcode'):
                    for field in ('pickcode','received_fid','received_at','receive_cid'):
                        record[field]=old.get(field,record[field])
                if old!=record:self.play_index.put(fid,record)
            if self.play_index.due():await self.play_index.flush()

        for group,write,phase_name in ((sides,sidecar,'writing_sidecars'),(videos,video,'writing_strm')):
            total_g=len(group)
            if total_g:
                emit(force=True,phase=phase_name,write_done=0,write_total=total_g)
            done_g=0
            for rel,item in group.items():
                if self.cancelled:raise asyncio.CancelledError()
                if group is sides:
                    folder=rel.parent
                    if folder.name.lower() in EXTRA_DIRS:folder=folder.parent
                    if folder not in folders:
                        done_g+=1;continue
                    base_root=spec['strm_directory']
                    if tv_dir:
                        stem_low=rel.stem.lower()
                        matched_root=stem_roots.get((folder,stem_low))
                        if not matched_root:
                            for (p_dir,v_stem),r_dir in stem_roots.items():
                                if p_dir==folder and (stem_low.startswith(v_stem+'.') or stem_low.startswith(v_stem+' ')):
                                    matched_root=r_dir;break
                        base_root=matched_root or folder_roots.get(folder) or (tv_dir if is_share_tv_relpath(str(rel)) else spec['strm_directory'])
                else:
                    base_root=video_roots.get(rel,spec['strm_directory'])
                path=os.path.join(base_root,str(rel))
                try:await write(str(rel),item,path)
                except Exception as exc:
                    if not is_name_too_long(exc):raise
                    stats['skipped']+=1
                done_g+=1
                emit(phase=phase_name,write_done=done_g,write_total=total_g)
            if total_g:
                emit(force=True,phase=phase_name,write_done=done_g,write_total=total_g)
        if not dry_run:
            await self.play_index.flush()
            if current!=previous:await self.save_manifest(key,current)
        return stats
