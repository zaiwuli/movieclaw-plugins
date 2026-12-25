"""MovieClaw library selection and CD2 paths."""
import asyncio
import posixpath
import time
from typing import Any, Dict, List, Optional
from providers import safe_error
from cd2_client import CD2Error, normalize_cd2_path
from yunpan_sources import normalize_title_key, sanitize_filename
from .models import _is_anime_from_genres, PluginSettings, PreviewRouteBody


# ---------------------------------------------------------------------------
# Path mapping & target folder helpers
# ---------------------------------------------------------------------------


def parse_root_map(raw: str) -> List[tuple]:
    pairs: List[tuple] = []
    for line in (raw or "").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        mc_prefix, cd2_prefix = line.split("=", 1)
        mc_p = normalize_cd2_path(mc_prefix.strip())
        cd2_p = normalize_cd2_path(cd2_prefix.strip())
        pairs.append((mc_p, cd2_p))
    pairs.sort(key=lambda item: len(item[0]), reverse=True)
    return pairs


def map_mc_to_cd2_path_ex(mc_path: str, root_map_raw: str) -> tuple[str, bool]:
    """Return ``(mapped_cd2_path, matched_rule)``."""
    norm = normalize_cd2_path(mc_path)
    pairs = parse_root_map(root_map_raw)
    for mc_p, cd2_p in pairs:
        if norm == mc_p:
            return cd2_p, True
        if norm.startswith(mc_p + "/"):
            return normalize_cd2_path(cd2_p + norm[len(mc_p) :]), True
    return norm, (len(pairs) == 0)


def map_mc_to_cd2_path(mc_path: str, root_map_raw: str) -> str:
    mapped, _ = map_mc_to_cd2_path_ex(mc_path, root_map_raw)
    return mapped


def build_entry_dir_name(title: str, year: Optional[int], tmdb_id: Optional[int] = None) -> str:
    clean = sanitize_filename(title) or "Untitled"
    base = f"{clean} ({year})" if year else clean
    if tmdb_id:
        return f"{base} {{tmdb-{tmdb_id}}}"
    return base


def _same_115_mount(path_a: str, path_b: str) -> bool:
    parts_a = [p for p in normalize_cd2_path(path_a).split("/") if p]
    parts_b = [p for p in normalize_cd2_path(path_b).split("/") if p]
    return bool(parts_a and parts_b and parts_a[0] == parts_b[0])



class RoutingMixin:
    async def _fetch_title_details_cached(self, title_ref: str) -> Dict[str, Any]:
        if not title_ref:
            return {}
        now = time.time()
        cached = self._detail_cache.get(title_ref)
        if cached and (now - cached[0]) < 600:
            return cached[1]
        try:
            res = await self.ops.call("discover.get-title-details", {"title_ref": title_ref})
            if isinstance(res, dict):
                self._detail_cache[title_ref] = (now, res)
                if len(self._detail_cache) > 120:
                    self._detail_cache.pop(next(iter(self._detail_cache)))
                return res
        except Exception as exc:
            self.log.debug("拉取作品详情失败 (%s): %s", title_ref, safe_error(exc))
        return {}

    async def search_tmdb_titles(self, query: str, kind: Optional[str] = None) -> List[Dict[str, Any]]:
        """Call MovieClaw search.titles and enrich with tmdb_id, year, is_anime, and homonym conflict flag."""
        found = await self.ops.call(
            "search.titles",
            {"query": query.strip(), "provider": "tmdb", "save_history": False},
        )
        titles = (found.get("titles") if isinstance(found, dict) else []) or []
        if kind in ("movie", "tv"):
            titles = [t for t in titles if (t.get("media_type") or t.get("kind")) == kind]

        normalized: List[Dict[str, Any]] = []
        for t in titles[:12]:
            if not isinstance(t, dict):
                continue
            item = dict(t)
            if not item.get("year") and item.get("release_year"):
                item["year"] = item["release_year"]
            if not item.get("media_type") and item.get("kind"):
                item["media_type"] = item["kind"]
            if not item.get("tmdb_id"):
                raw_id = item.get("external_id") or item.get("id") or ""
                if str(raw_id).isdigit():
                    item["tmdb_id"] = int(raw_id)
                elif isinstance(item.get("title_ref"), str):
                    parts = item["title_ref"].split(":")
                    if parts and parts[-1].isdigit():
                        item["tmdb_id"] = int(parts[-1])
            item["is_anime"] = bool(
                item.get("is_anime")
                or _is_anime_from_genres(item.get("genres"), item.get("genre_ids"))
            )
            normalized.append(item)

        # Count normalized titles to spot homonym conflicts (e.g., 雪中悍刀行 anime vs live-action)
        title_counts: Dict[str, int] = {}
        for it in normalized:
            k = normalize_title_key(it.get("title") or it.get("name") or "")
            if k:
                title_counts[k] = title_counts.get(k, 0) + 1

        # Enrich top items lacking genres/original_title/country or involved in homonym conflicts via discover.get-title-details
        to_enrich = [
            it for it in normalized[:6]
            if it.get("title_ref") and (
                not it.get("genres")
                or not it.get("original_title")
                or not it.get("country")
                or title_counts.get(normalize_title_key(it.get("title") or ""), 0) > 1
            )
        ]
        if to_enrich:
            details_list = await asyncio.gather(
                *(self._fetch_title_details_cached(str(it["title_ref"])) for it in to_enrich),
                return_exceptions=True,
            )
            for it, det in zip(to_enrich, details_list):
                if not isinstance(det, dict) or not det:
                    continue
                t_obj = det.get("title") if isinstance(det.get("title"), dict) else {}
                meta_obj = det.get("metadata") if isinstance(det.get("metadata"), dict) else {}
                genres = t_obj.get("genres") or det.get("genres") or it.get("genres") or []
                genre_ids = t_obj.get("genre_ids") or det.get("genre_ids") or it.get("genre_ids")
                if genres:
                    it["genres"] = genres
                if _is_anime_from_genres(genres, genre_ids):
                    it["is_anime"] = True
                orig = t_obj.get("original_title") or det.get("original_title") or meta_obj.get("original_title")
                if orig and not it.get("original_title"):
                    it["original_title"] = str(orig).strip()
                eng = meta_obj.get("english_title") or t_obj.get("english_title") or det.get("english_title")
                if eng and not it.get("english_title"):
                    it["english_title"] = str(eng).strip()
                raw_aliases = []
                for bucket in (it.get("aliases"), meta_obj.get("aliases"), det.get("aliases")):
                    if isinstance(bucket, list):
                        raw_aliases.extend(bucket)
                    elif bucket:
                        raw_aliases.append(bucket)
                raw_aliases.extend((meta_obj.get("chinese_title"), t_obj.get("title")))
                aliases: List[str] = []
                seen_aliases = set()
                for raw_a in raw_aliases:
                    if isinstance(raw_a, dict):
                        raw_a = raw_a.get("name") or raw_a.get("title")
                    s = str(raw_a or "").strip()
                    if s and s not in seen_aliases:
                        seen_aliases.add(s)
                        aliases.append(s)
                if aliases:
                    it["aliases"] = aliases
                for ckey in ("country", "countries", "origin_country", "production_countries"):
                    cval = meta_obj.get(ckey) or t_obj.get(ckey) or det.get(ckey)
                    if cval and not it.get(ckey):
                        it[ckey] = cval

        # Flag homonym conflict when same normalized title appears with both anime and live-action (or multiple TV entries)
        by_norm: Dict[str, List[Dict[str, Any]]] = {}
        for it in normalized:
            k = normalize_title_key(it.get("title") or it.get("name") or "")
            if k:
                by_norm.setdefault(k, []).append(it)
        for grp in by_norm.values():
            anime_flags = {bool(x.get("is_anime")) for x in grp}
            conflict = len(anime_flags) > 1 or (len(grp) > 1 and len({x.get("tmdb_id") for x in grp if x.get("tmdb_id")}) > 1)
            for x in grp:
                x["has_homonym_conflict"] = conflict

        return normalized

    # ------------------------------------------------------------------
    # MovieClaw Native Auto-Routing (subscriptions.preview-download-routing first!)
    # ------------------------------------------------------------------

    async def resolve_auto_library(
        self,
        title: str,
        kind: str,
        year: Optional[int] = None,
        tmdb_id: Optional[int] = None,
    ) -> Dict[str, Any]:
        """Use MovieClaw's native ``subscriptions.preview-download-routing`` (direct by tmdb_id)
        with safe fallback to ``dl.resolve-target`` (never blindly selecting ``pool[0]``).
        """
        clean_title = (title or "").strip()
        norm_kind = kind if kind in ("movie", "tv") else "tv"

        # 1. Preferred path when tmdb_id is known: direct collection-scope routing (works with ZERO downloaders!)
        if tmdb_id:
            try:
                q_params: Dict[str, Any] = {
                    "kind": norm_kind,
                    "tmdb_id": int(tmdb_id),
                }
                if clean_title:
                    q_params["title"] = clean_title
                if year:
                    try:
                        q_params["year"] = int(year)
                    except (TypeError, ValueError):
                        pass
                res = await self.ops.call("subscriptions.preview-download-routing", q_params)
                if isinstance(res, dict) and res.get("library_id"):
                    return {
                        "library_id": int(res["library_id"]),
                        "library_name": str(res.get("library_name") or ""),
                        "route_matched": bool(res.get("route_matched")),
                        "route_reason": str(res.get("route_reason") or ""),
                        "entry_dir": res.get("entry_dir"),
                        "source": "subscriptions.preview-download-routing",
                        "warning": "",
                    }
            except Exception as exc:
                self.log.debug("subscriptions.preview-download-routing 调用失败 (%s, tmdb=%s): %s", clean_title, tmdb_id, safe_error(exc))

        # 2. Fallback: dl.resolve-target (strict verification only — NEVER blindly confirm pool[0]!)
        if clean_title:
            base_payload: Dict[str, Any] = {
                "kind": norm_kind,
                "title": clean_title,
                "hint": clean_title,
            }
            if year:
                try:
                    base_payload["year"] = int(year)
                except (TypeError, ValueError):
                    pass

            attempts: List[Dict[str, Any]] = []
            if tmdb_id:
                try:
                    with_id = dict(base_payload)
                    with_id["selected_tmdb_id"] = int(tmdb_id)
                    with_id["selected_kind"] = norm_kind
                    attempts.append(with_id)
                except (TypeError, ValueError):
                    pass
            attempts.append(base_payload)

            for payload in attempts:
                try:
                    res = await self.ops.call("dl.resolve-target", payload)
                except Exception as exc:
                    self.log.debug("dl.resolve-target 调用失败 (%s): %s", clean_title, safe_error(exc))
                    continue
                if not isinstance(res, dict):
                    continue
                if res.get("status") == "ready" and res.get("library_id"):
                    # Guard: if caller gave a specific tmdb_id, reject ready result for a DIFFERENT tmdb_id!
                    if tmdb_id and res.get("tmdb_id") and int(res["tmdb_id"]) != int(tmdb_id):
                        self.log.warning(
                            "dl.resolve-target 收敛到不同作品 (want=%s, got=%s)，拒绝误用该分库结果",
                            tmdb_id,
                            res.get("tmdb_id"),
                        )
                        continue
                    return {
                        "library_id": int(res["library_id"]),
                        "library_name": str(res.get("library_name") or ""),
                        "route_matched": bool(res.get("route_matched")),
                        "route_reason": str(res.get("route_reason") or ""),
                        "entry_dir": res.get("entry_dir"),
                        "source": "dl.resolve-target",
                        "warning": "",
                    }
                # Only confirm ambiguous candidate if EXACT tmdb_id matches, or unique exact normalized title match
                cands = res.get("candidates") or []
                if res.get("status") == "ambiguous" and cands and "selected_tmdb_id" not in payload:
                    same_kind = [c for c in cands if isinstance(c, dict) and c.get("kind") == norm_kind]
                    picked_cand = None
                    if tmdb_id:
                        picked_cand = next((c for c in same_kind if str(c.get("tmdb_id")) == str(tmdb_id)), None)
                    else:
                        want_norm = normalize_title_key(clean_title)
                        exact = [c for c in same_kind if normalize_title_key(c.get("title") or "") == want_norm]
                        if year and len(exact) > 1:
                            exact = [c for c in exact if c.get("year") and abs(int(c["year"]) - int(year)) <= 1]
                        if len(exact) == 1:
                            picked_cand = exact[0]
                    if picked_cand and picked_cand.get("tmdb_id"):
                        try:
                            confirm_payload = dict(base_payload)
                            confirm_payload["selected_tmdb_id"] = int(picked_cand["tmdb_id"])
                            confirm_payload["selected_kind"] = picked_cand.get("kind") or norm_kind
                            res2 = await self.ops.call("dl.resolve-target", confirm_payload)
                            if isinstance(res2, dict) and res2.get("status") == "ready" and res2.get("library_id"):
                                return {
                                    "library_id": int(res2["library_id"]),
                                    "library_name": str(res2.get("library_name") or ""),
                                    "route_matched": bool(res2.get("route_matched")),
                                    "route_reason": str(res2.get("route_reason") or ""),
                                    "entry_dir": res2.get("entry_dir"),
                                    "source": "dl.resolve-target",
                                    "warning": "",
                                }
                        except Exception as exc:
                            self.log.debug("dl.resolve-target 二次确认失败 (%s): %s", clean_title, safe_error(exc))

        return {
            "library_id": None,
            "library_name": "",
            "route_matched": False,
            "route_reason": "未命中 MovieClaw 自动分库，将回落默认媒体库",
            "entry_dir": None,
            "source": "default_fallback",
            "warning": "未能通过 MovieClaw 路由接口确认目标库",
        }

    async def resolve_auto_library_id(
        self,
        title: str,
        kind: str,
        year: Optional[int] = None,
        tmdb_id: Optional[int] = None,
    ) -> Optional[int]:
        """Backward-compatible helper returning only ``library_id``."""
        info = await self.resolve_auto_library(title, kind, year=year, tmdb_id=tmdb_id)
        return info.get("library_id")

    async def _list_mc_libraries(self) -> List[Dict[str, Any]]:
        libs_raw = await self.ops.call("library.list", {"scope": "all"})
        libs = libs_raw.get("items") if isinstance(libs_raw, dict) else libs_raw
        return [lb for lb in (libs or []) if isinstance(lb, dict)]

    @staticmethod
    def _pick_library_root(chosen: Dict[str, Any]) -> tuple[str, bool]:
        """Pick primary cloud folder (``is_primary=True`` first), falling back to ``primary_root``."""
        cloud_folders = chosen.get("cloud_folders") or []
        if cloud_folders:
            primary_cf = next((f for f in cloud_folders if isinstance(f, dict) and f.get("is_primary")), None)
            picked_cf = primary_cf or cloud_folders[0]
            if isinstance(picked_cf, dict):
                p = picked_cf.get("display_path") or picked_cf.get("path") or ""
                if p:
                    return p, True
        primary_root = chosen.get("primary_root") or ""
        if primary_root:
            return str(primary_root), False
        root_paths = chosen.get("root_paths") or []
        if root_paths:
            return str(root_paths[0]), False
        return "", False

    async def resolve_target_paths(
        self, sub: Dict[str, Any], settings: PluginSettings, *, allow_missing_root: bool = False
    ) -> Dict[str, Any]:
        """Resolve MovieClaw library, MC root, entry_dir (aligned with MovieClaw template), and CD2 path."""
        libs = await self._list_mc_libraries()
        kind = sub.get("kind") or "tv"

        chosen = None
        route_info: Dict[str, Any] = {
            "route_matched": sub.get("route_matched"),
            "route_reason": sub.get("route_reason") or "",
            "entry_dir": None,
            "source": "manual" if sub.get("library_id") and not sub.get("auto_library", True) else "auto",
        }
        wanted_id = sub.get("library_id")
        if wanted_id is None:
            route_info = await self.resolve_auto_library(
                sub.get("title") or "",
                kind,
                year=sub.get("year"),
                tmdb_id=sub.get("tmdb_id"),
            )
            wanted_id = route_info.get("library_id")

        if wanted_id is not None:
            chosen = next((lb for lb in libs if str(lb.get("id")) == str(wanted_id)), None)
            if chosen is None and sub.get("auto_library") is False:
                raise CD2Error("手选媒体库暂不可用，请刷新或改选媒体库")

        fallback_warning = ""
        if chosen is None:
            # Strict fallback order: is_default=True -> same kind with empty match_rules -> same kind first
            same_kind = [lb for lb in libs if lb.get("kind") == kind]
            chosen = next((lb for lb in same_kind if lb.get("is_default")), None)
            if chosen is None:
                chosen = next((lb for lb in same_kind if not (lb.get("match_rules") or [])), None)
            if chosen is None and same_kind:
                chosen = same_kind[0]
                fallback_warning = f"未找到默认库，临时回退到「{chosen.get('name')}」"
            elif chosen is not None and not route_info.get("route_reason"):
                route_info["route_reason"] = f"未命中收藏范围，回落默认库「{chosen.get('name')}」"
                route_info["route_matched"] = False
        if chosen is None and libs:
            chosen = libs[0]
            fallback_warning = f"无同类型库，回退到「{chosen.get('name')}」"
        if not chosen:
            if allow_missing_root:
                return {
                    "library_id": None,
                    "library_name": "",
                    "mc_entry_path": "",
                    "cd2_entry_path": "",
                    "cd2_dest_dir": "",
                    "route_matched": False,
                    "route_reason": "MovieClaw 中尚未创建任何媒体库",
                    "mapping_ok": False,
                    "same_mount": False,
                    "is_cloud_folder": False,
                    "warning": "MovieClaw 中未找到可用的媒体库",
                }
            raise CD2Error("MovieClaw 中未找到可用的媒体库")

        mc_root, is_cloud = self._pick_library_root(chosen)
        if not mc_root:
            warn_msg = f"媒体库「{chosen.get('name')}」未绑定 115 网盘目录或根路径"
            if allow_missing_root:
                return {
                    "library_id": chosen["id"],
                    "library_name": chosen.get("name") or "",
                    "mc_entry_path": "",
                    "cd2_entry_path": "",
                    "cd2_dest_dir": "",
                    "route_matched": route_info.get("route_matched"),
                    "route_reason": route_info.get("route_reason") or "",
                    "mapping_ok": False,
                    "same_mount": False,
                    "is_cloud_folder": False,
                    "warning": warn_msg,
                }
            raise CD2Error("媒体库未绑定 115 网盘目录或根路径，请检查媒体库设置")

        # Align entry folder name with MovieClaw's rendered entry_dir when available!
        mc_entry_dir = route_info.get("entry_dir")
        if isinstance(mc_entry_dir, str) and mc_entry_dir.strip():
            entry_dir_name = posixpath.basename(normalize_cd2_path(mc_entry_dir))
        else:
            entry_dir_name = build_entry_dir_name(
                sub["title"], sub.get("year"), sub.get("tmdb_id")
            )

        mc_entry_path = normalize_cd2_path(posixpath.join(mc_root, entry_dir_name))
        cd2_entry_path, mapping_ok = map_mc_to_cd2_path_ex(mc_entry_path, settings.cd2_root_map)
        if kind == "tv":
            season = int(sub.get("season") or 1)
            cd2_dest_dir = normalize_cd2_path(posixpath.join(cd2_entry_path, f"Season {season:02d}"))
        else:
            cd2_dest_dir = cd2_entry_path

        same_mount = _same_115_mount(settings.staging_root, cd2_dest_dir) if settings.staging_root else True
        warnings = [w for w in (fallback_warning,) if w]
        if not mapping_ok:
            warnings.append(f"路径「{mc_entry_path}」未命中 cd2_root_map 映射规则")
        elif not same_mount:
            warnings.append(f"映射后目录「{cd2_dest_dir}」与暂存目录「{settings.staging_root}」不在同一 CD2 挂载根下")

        return {
            "library_id": chosen["id"],
            "library_name": chosen.get("name") or "",
            "mc_entry_path": mc_entry_path,
            "cd2_entry_path": cd2_entry_path,
            "cd2_dest_dir": cd2_dest_dir,
            "route_matched": route_info.get("route_matched"),
            "route_reason": route_info.get("route_reason") or "",
            "mapping_ok": mapping_ok,
            "same_mount": same_mount,
            "is_cloud_folder": is_cloud,
            "warning": "；".join(warnings),
        }

    async def preview_route(self, body: PreviewRouteBody) -> Dict[str, Any]:
        """Read-only route & destination path preview for #dock and #subDetailPanel."""
        settings = await self.get_settings()
        pseudo_sub = {
            "title": body.title.strip(),
            "kind": body.kind,
            "year": body.year,
            "tmdb_id": body.tmdb_id,
            "library_id": body.library_id,
            "auto_library": body.library_id is None,
            "season": body.season,
        }
        info = await self.resolve_target_paths(pseudo_sub, settings, allow_missing_root=True)
        if body.library_id is not None and not info.get("route_reason"):
            info["route_reason"] = f"已手动指定媒体库「{info.get('library_name') or body.library_id}」"
        return info
