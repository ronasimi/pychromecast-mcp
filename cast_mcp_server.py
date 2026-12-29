#!/usr/bin/env python3
"""Google Cast MCP Server (stdio, pychromecast + ytmusicapi + yt-dlp).

Provides rich media info, playback/volume control, YouTube Music search & playback,
and full Cast v2 playlist/queue management (load, add, list, next/prev/jump/remove/repeat).
"""
from __future__ import annotations

import json
import mimetypes
import os
import re
import shutil
import subprocess
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

PROTOCOL_VERSION = "2025-06-18"
SERVER_INFO = {"name": "sleipnir-cast-mcp", "version": "1.0.0"}

ADVERTISE_IP = os.environ.get("CAST_ADVERTISE_IP", "127.0.0.1")
MEDIA_PORT = int(os.environ.get("CAST_MEDIA_PORT", "8942"))
MEDIA_CACHE_DIR = Path(os.environ.get("CAST_MEDIA_CACHE", "/tmp/sleipnir-cast-cache"))
MEDIA_CACHE_DIR.mkdir(parents=True, exist_ok=True)
YT_DLP_BIN = os.environ.get("CAST_YTDLP_BIN") or shutil.which("yt-dlp") or "yt-dlp"

_CAST_LOCK = threading.RLock()
_CAST_CONNECTIONS: dict[str, Any] = {}          # "host:port" -> Chromecast
_RAW_MEDIA_STATE: dict[str, dict[str, Any]] = {}  # "host:port" -> latest raw MEDIA_STATUS / QUEUE_*
_LOCAL_QUEUES: dict[str, list[dict[str, Any]]] = {}  # "host:port" -> locally queued items fallback
_QUEUE_EVENTS: dict[str, dict[str, threading.Event]] = {}  # "host:port" -> {"ids": Event, "items": Event}
_MEDIA_SERVER_STARTED = False
_MEDIA_SERVER_LOCK = threading.Lock()


# ---- Local Range-capable HTTP media server for cached YouTube Music / local tracks ----

class _MediaHandler(BaseHTTPRequestHandler):
    def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
        return

    def do_HEAD(self) -> None:
        self._serve(head_only=True)

    def do_GET(self) -> None:
        self._serve(head_only=False)

    def _serve(self, head_only: bool) -> None:
        parsed = urllib.parse.urlparse(self.path)
        if not parsed.path.startswith("/media/"):
            self.send_error(404)
            return
        name = Path(urllib.parse.unquote(parsed.path[len("/media/"):])).name
        fpath = (MEDIA_CACHE_DIR / name).resolve()
        if not fpath.is_file() or fpath.parent != MEDIA_CACHE_DIR.resolve():
            self.send_error(404)
            return
        size = fpath.stat().st_size
        ctype = _guess_content_type(fpath.name)
        range_hdr = self.headers.get("Range")
        start, end = 0, size - 1
        status = 200
        if range_hdr and range_hdr.startswith("bytes="):
            m = re.match(r"bytes=(\d*)-(\d*)", range_hdr.strip())
            if m:
                s_str, e_str = m.group(1), m.group(2)
                if s_str:
                    start = int(s_str)
                if e_str:
                    end = min(int(e_str), size - 1)
                if start > end or start >= size:
                    self.send_response(416)
                    self.send_header("Content-Range", f"bytes */{size}")
                    self.end_headers()
                    return
                status = 206
        length = end - start + 1
        self.send_response(status)
        self.send_header("Content-Type", ctype)
        self.send_header("Accept-Ranges", "bytes")
        self.send_header("Content-Length", str(length))
        if status == 206:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.end_headers()
        if head_only:
            return
        with fpath.open("rb") as f:
            f.seek(start)
            remaining = length
            while remaining > 0:
                chunk = f.read(min(65536, remaining))
                if not chunk:
                    break
                try:
                    self.wfile.write(chunk)
                except BrokenPipeError:
                    break
                remaining -= len(chunk)


def _ensure_media_server() -> None:
    global _MEDIA_SERVER_STARTED
    if _MEDIA_SERVER_STARTED:
        return
    with _MEDIA_SERVER_LOCK:
        if _MEDIA_SERVER_STARTED:
            return
        class _ReusableHTTPServer(ThreadingHTTPServer):
            allow_reuse_address = True
            daemon_threads = True
        srv = _ReusableHTTPServer(("0.0.0.0", MEDIA_PORT), _MediaHandler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        _MEDIA_SERVER_STARTED = True


def _guess_content_type(filename_or_url: str) -> str:
    ext = Path(urllib.parse.urlparse(filename_or_url).path).suffix.lstrip(".").lower()
    mapping = {
        "m4a": "audio/mp4",
        "mp4": "audio/mp4",
        "mp3": "audio/mpeg",
        "webm": "audio/webm",
        "opus": "audio/ogg",
        "ogg": "audio/ogg",
        "flac": "audio/flac",
        "wav": "audio/wav",
        "m3u8": "application/x-mpegURL",
    }
    if ext in mapping:
        return mapping[ext]
    guess, _ = mimetypes.guess_type(filename_or_url)
    return guess or "audio/mp4"


def _prune_media_cache(max_bytes: int = 250 * 1024 * 1024) -> None:
    files = sorted(MEDIA_CACHE_DIR.glob("*.*"), key=lambda p: p.stat().st_mtime)
    total = sum(p.stat().st_size for p in files if p.is_file())
    for p in files:
        if total <= max_bytes:
            break
        try:
            sz = p.stat().st_size
            p.unlink()
            total -= sz
        except OSError:
            pass


# ---- Chromecast connection & Cast v2 raw message interception ----

def _cast_key(cc: Any) -> str:
    return f"{cc.cast_info.host}:{cc.cast_info.port}"


def _hook_media_controller(cc: Any) -> None:
    key = _cast_key(cc)
    mc = cc.media_controller
    if getattr(mc, "_sleipnir_hooked", False):
        return
    _RAW_MEDIA_STATE.setdefault(key, {})
    _QUEUE_EVENTS.setdefault(key, {"ids": threading.Event(), "items": threading.Event()})
    orig_receive = mc.receive_message

    def _wrapped_receive(message: Any, data: dict[str, Any]) -> bool:
        try:
            msg_type = data.get("type") if isinstance(data, dict) else None
            st = _RAW_MEDIA_STATE.setdefault(key, {})
            if msg_type == "MEDIA_STATUS":
                statuses = data.get("status") or []
                if statuses:
                    s0 = statuses[0]
                    st["media_status"] = s0
                    st["media_status_ts"] = time.time()
                    if "items" in s0:
                        st["status_items"] = s0["items"]
            elif msg_type == "QUEUE_ITEM_IDS":
                st["queue_item_ids"] = data.get("itemIds") or []
                st["queue_item_ids_ts"] = time.time()
                ev = _QUEUE_EVENTS.get(key, {}).get("ids")
                if ev:
                    ev.set()
                return True
            elif msg_type == "QUEUE_ITEMS":
                st["queue_items"] = data.get("items") or []
                st["queue_items_ts"] = time.time()
                ev = _QUEUE_EVENTS.get(key, {}).get("items")
                if ev:
                    ev.set()
                return True
            elif msg_type == "QUEUE_CHANGE":
                st["last_queue_change"] = data
                return True
        except Exception:
            pass
        return orig_receive(message, data)

    mc.receive_message = _wrapped_receive
    mc._sleipnir_hooked = True


def _discover_casts(timeout: float = 4.0):
    import pychromecast
    return pychromecast.get_chromecasts(timeout=timeout)


def _get_live_cast(device: str, timeout: float = 4.0):
    target = device.strip().lower()
    if not target:
        raise ValueError("device name or IP is required")
    for cc in list(_CAST_CONNECTIONS.values()):
        ci = cc.cast_info
        name_l = (ci.friendly_name or "").lower()
        host_l = (ci.host or "").lower()
        if name_l == target or host_l == target or target in name_l:
            try:
                if cc.socket_client and cc.socket_client.is_connected:
                    _hook_media_controller(cc)
                    return cc
            except Exception:
                pass

    chromecasts, browser = _discover_casts(timeout=timeout)
    chosen = None
    try:
        for cc in chromecasts:
            ci = cc.cast_info
            if (ci.friendly_name or "").lower() == target or (ci.host or "").lower() == target:
                chosen = cc
                break
        if chosen is None:
            for cc in chromecasts:
                ci = cc.cast_info
                if target in (ci.friendly_name or "").lower():
                    chosen = cc
                    break
        if chosen is None:
            avail = ", ".join(sorted({c.cast_info.friendly_name for c in chromecasts})) or "none"
            raise ValueError(f"Cast device {device!r} not found. Available: {avail}")
        key = _cast_key(chosen)
        old = _CAST_CONNECTIONS.pop(key, None)
        if old is not None and old is not chosen:
            try:
                old.disconnect(timeout=1.0)
            except Exception:
                pass
        chosen.wait(timeout=8.0)
    finally:
        browser.stop_discovery()

    _hook_media_controller(chosen)
    _CAST_CONNECTIONS[_cast_key(chosen)] = chosen
    return chosen


def _ensure_default_receiver(cc: Any) -> None:
    """Launch DefaultMediaReceiver if no media session is active."""
    mc = cc.media_controller
    if not cc.app_id or not mc.status.media_session_id:
        mc.launch()
        deadline = time.time() + 8.0
        while time.time() < deadline and not cc.app_id:
            time.sleep(0.2)


# ---- Rich media info extraction ----

def _extract_rich_status(cc: Any) -> dict[str, Any]:
    ci = cc.cast_info
    st = cc.status
    mc = cc.media_controller
    ms = mc.status if mc else None
    raw_st = _RAW_MEDIA_STATE.get(_cast_key(cc), {}).get("media_status") or {}

    info: dict[str, Any] = {
        "device": {
            "friendly_name": ci.friendly_name,
            "model_name": ci.model_name,
            "cast_type": ci.cast_type,
            "host": ci.host,
            "port": ci.port,
            "uuid": str(ci.uuid) if ci.uuid else None,
        },
        "app": {
            "display_name": st.display_name if st else None,
            "app_id": st.app_id if st else None,
            "status_text": st.status_text if st else None,
            "is_stand_by": st.is_stand_by if st else None,
            "is_active_input": st.is_active_input if st else None,
        },
        "volume": {
            "level": round(st.volume_level, 3) if st else None,
            "percent": int(round(st.volume_level * 100)) if st else None,
            "muted": st.volume_muted if st else None,
        },
    }

    if ms and ms.player_state and ms.player_state != "UNKNOWN":
        meta = dict(ms.media_metadata or {})
        raw_media = raw_st.get("media") or {}
        raw_meta = raw_media.get("metadata") or {}
        if not meta and raw_meta:
            meta = dict(raw_meta)

        cur_t = ms.adjusted_current_time if ms.adjusted_current_time is not None else ms.current_time
        dur = ms.duration
        pct = round((cur_t / dur) * 100.0, 1) if (cur_t is not None and dur and dur > 0) else None

        images = []
        for img in (ms.images or []):
            images.append({"url": img.url, "width": img.width, "height": img.height})
        if not images and isinstance(meta.get("images"), list):
            images = meta["images"]

        info["media"] = {
            "player_state": ms.player_state,
            "idle_reason": ms.idle_reason,
            "stream_type": ms.stream_type,
            "content_id": ms.content_id,
            "content_type": ms.content_type,
            "media_session_id": ms.media_session_id,
            "playback_rate": ms.playback_rate,
            "current_time_sec": round(cur_t, 1) if cur_t is not None else None,
            "duration_sec": round(dur, 1) if dur is not None else None,
            "progress_percent": pct,
            "title": ms.title or meta.get("title"),
            "subtitle": meta.get("subtitle"),
            "artist": ms.artist or meta.get("artist"),
            "album_name": ms.album_name or meta.get("albumName"),
            "album_artist": ms.album_artist or meta.get("albumArtist"),
            "series_title": ms.series_title or meta.get("seriesTitle"),
            "season": ms.season,
            "episode": ms.episode,
            "track": ms.track or meta.get("trackNumber"),
            "release_date": meta.get("releaseDate"),
            "images": images,
            "subtitle_tracks": ms.subtitle_tracks or [],
            "current_subtitle_tracks": ms.current_subtitle_tracks or [],
            "custom_data": ms.media_custom_data or None,
        }
        info["queue"] = {
            "current_item_id": raw_st.get("currentItemId"),
            "loading_item_id": raw_st.get("loadingItemId"),
            "preloaded_item_id": raw_st.get("preloadedItemId"),
            "repeat_mode": raw_st.get("repeatMode"),
            "supports_queue_next": bool(ms.supports_queue_next),
            "supports_queue_prev": bool(ms.supports_queue_prev),
            "supports_pause": bool(ms.supports_pause),
            "supports_seek": bool(ms.supports_seek),
            "supports_skip_forward": bool(ms.supports_skip_forward),
            "supports_skip_backward": bool(ms.supports_skip_backward),
            "status_items_count": len(raw_st.get("items") or []),
        }
    else:
        info["media"] = None
        info["queue"] = None

    return info


# ---- YouTube Music & yt-dlp helpers ----

def _download_yt_audio(vid: str) -> tuple[Path, str]:
    vid = re.sub(r"[^A-Za-z0-9_-]", "", vid)
    if not vid:
        raise ValueError("invalid YouTube video id")
    cached = [
        p for p in MEDIA_CACHE_DIR.glob(f"{vid}.*")
        if p.suffix.lower() in (".m4a", ".mp4", ".mp3", ".webm", ".opus") and p.stat().st_size > 4096
    ]
    if cached:
        media_file = cached[0]
        media_file.touch()
    else:
        _prune_media_cache()
        out_tmpl = str(MEDIA_CACHE_DIR / f"{vid}.%(ext)s")
        proc = subprocess.run(
            [
                YT_DLP_BIN,
                "-f", "bestaudio[ext=m4a]/bestaudio[ext=mp4]/bestaudio",
                "--no-playlist",
                "--no-part",
                "-o", out_tmpl,
                f"https://music.youtube.com/watch?v={vid}",
            ],
            capture_output=True,
            text=True,
            timeout=90,
        )
        if proc.returncode != 0:
            raise RuntimeError(f"yt-dlp failed for {vid}: {proc.stderr.strip()[:300]}")
        found = [
            p for p in MEDIA_CACHE_DIR.glob(f"{vid}.*")
            if p.suffix.lower() in (".m4a", ".mp4", ".mp3", ".webm", ".opus")
        ]
        if not found:
            raise RuntimeError(f"yt-dlp produced no audio file for {vid}")
        media_file = found[0]
        if media_file.suffix.lower() in (".m4a", ".mp4"):
            raw_hdr = media_file.read_bytes()[:16]
            if b"dash" in raw_hdr:
                fixed = MEDIA_CACHE_DIR / f"{vid}.fixed.m4a"
                remux = subprocess.run(
                    ["ffmpeg", "-y", "-v", "error", "-i", str(media_file), "-vn", "-c:a", "copy", "-movflags", "+faststart", str(fixed)],
                    capture_output=True,
                    text=True,
                    timeout=30,
                )
                if remux.returncode == 0 and fixed.is_file() and fixed.stat().st_size > 4096:
                    fixed.replace(media_file)
                else:
                    fixed.unlink(missing_ok=True)
    return media_file, _guess_content_type(media_file.name)


def _resolve_ytm_song(query: str) -> dict[str, Any]:
    _ensure_media_server()
    from ytmusicapi import YTMusic
    yt = YTMusic()
    results = yt.search(query, filter="songs", limit=3) or yt.search(query, filter="videos", limit=3)
    if not results:
        raise ValueError(f"no YouTube Music matches found for {query!r}")
    pick = next((r for r in results if r.get("videoId")), None)
    if not pick:
        raise ValueError(f"no playable videoId found for {query!r}")
    vid = str(pick["videoId"])
    title = pick.get("title") or query
    artists = ", ".join(a.get("name", "") for a in (pick.get("artists") or []) if a.get("name"))
    album = (pick.get("album") or {}).get("name") if isinstance(pick.get("album"), dict) else None
    thumbs = pick.get("thumbnails") or []
    thumb = thumbs[-1].get("url") if thumbs else None

    media_file, ctype = _download_yt_audio(vid)
    return {
        "video_id": vid,
        "title": title,
        "artist": artists or None,
        "album": album,
        "thumb": thumb,
        "url": f"http://{ADVERTISE_IP}:{MEDIA_PORT}/media/{media_file.name}",
        "content_type": ctype,
        "size_bytes": media_file.stat().st_size,
    }


def _resolve_playlist_url(playlist_url: str, max_items: int = 15) -> list[dict[str, Any]]:
    _ensure_media_server()
    proc = subprocess.run(
        [YT_DLP_BIN, "--flat-playlist", "-J", "--playlist-end", str(max_items), playlist_url],
        capture_output=True,
        text=True,
        timeout=45,
    )
    if proc.returncode != 0:
        raise RuntimeError(f"yt-dlp playlist extraction failed: {proc.stderr.strip()[:300]}")
    payload = json.loads(proc.stdout)
    entries = payload.get("entries") or ([payload] if payload.get("id") else [])
    resolved: list[dict[str, Any]] = []
    for ent in entries[:max_items]:
        vid = ent.get("id")
        if not vid:
            continue
        media_file, ctype = _download_yt_audio(str(vid))
        thumbs = ent.get("thumbnails") or []
        thumb = thumbs[-1].get("url") if thumbs else ent.get("thumbnail")
        resolved.append({
            "video_id": str(vid),
            "title": ent.get("title") or str(vid),
            "artist": ent.get("uploader") or ent.get("channel") or ent.get("artist"),
            "album": payload.get("title"),
            "thumb": thumb,
            "url": f"http://{ADVERTISE_IP}:{MEDIA_PORT}/media/{media_file.name}",
            "content_type": ctype,
        })
    if not resolved:
        raise ValueError(f"No playable entries found in playlist: {playlist_url}")
    return resolved


def _resolve_item(spec: dict[str, Any]) -> dict[str, Any]:
    if spec.get("query"):
        return _resolve_ytm_song(str(spec["query"]))
    url = str(spec.get("url") or "").strip()
    if not url.startswith(("http://", "https://")):
        raise ValueError("Each item must have either url (http/https) or query (YouTube Music search)")
    if any(h in url for h in ("youtube.com/watch", "youtu.be/", "music.youtube.com/watch")):
        m = re.search(r"(?:v=|youtu\.be/)([A-Za-z0-9_-]{11})", url)
        if m:
            _ensure_media_server()
            vid = m.group(1)
            media_file, ctype = _download_yt_audio(vid)
            return {
                "video_id": vid,
                "title": spec.get("title") or vid,
                "artist": spec.get("artist"),
                "album": spec.get("album"),
                "thumb": spec.get("thumb"),
                "url": f"http://{ADVERTISE_IP}:{MEDIA_PORT}/media/{media_file.name}",
                "content_type": spec.get("content_type") or ctype,
            }
    return {
        "url": url,
        "content_type": spec.get("content_type") or _guess_content_type(url),
        "title": spec.get("title"),
        "subtitle": spec.get("subtitle"),
        "artist": spec.get("artist"),
        "album": spec.get("album"),
        "thumb": spec.get("thumb"),
    }


def _build_queue_item(track: dict[str, Any], autoplay: bool = True) -> dict[str, Any]:
    meta: dict[str, Any] = {"metadataType": 3}  # 3 = MUSIC_TRACK
    if track.get("title"):
        meta["title"] = track["title"]
    if track.get("subtitle"):
        meta["subtitle"] = track["subtitle"]
    if track.get("artist"):
        meta["artist"] = track["artist"]
    if track.get("album"):
        meta["albumName"] = track["album"]
    if track.get("thumb"):
        meta["images"] = [{"url": track["thumb"]}]
    return {
        "autoplay": autoplay,
        "preloadTime": 5,
        "media": {
            "contentId": track["url"],
            "streamType": "BUFFERED",
            "contentType": track.get("content_type") or "audio/mp4",
            "metadata": meta,
        },
    }


# ---- Tool implementations ----

def tool_cast_list(args: dict[str, Any]) -> str:
    timeout = min(10.0, max(2.0, float(args.get("timeout", 4.0))))
    with _CAST_LOCK:
        chromecasts, browser = _discover_casts(timeout=timeout)
        try:
            devices = []
            seen = set()
            for cc in chromecasts:
                ci = cc.cast_info
                k = (ci.friendly_name, ci.host, ci.port)
                if k in seen:
                    continue
                seen.add(k)
                devices.append({
                    "friendly_name": ci.friendly_name,
                    "model_name": ci.model_name,
                    "cast_type": ci.cast_type,
                    "host": ci.host,
                    "port": ci.port,
                    "uuid": str(ci.uuid) if ci.uuid else None,
                })
            return json.dumps({"count": len(devices), "devices": devices}, indent=2)
        finally:
            browser.stop_discovery()


def tool_cast_status(args: dict[str, Any]) -> str:
    device = str(args["device"])
    with _CAST_LOCK:
        cc = _get_live_cast(device)
        try:
            cc.media_controller.update_status()
            time.sleep(0.35)
        except Exception:
            pass
        return json.dumps(_extract_rich_status(cc), indent=2)


def tool_cast_volume(args: dict[str, Any]) -> str:
    device = str(args["device"])
    level = args.get("level")
    delta = args.get("delta")
    mute = args.get("mute")
    if level is None and delta is None and mute is None:
        raise ValueError("Provide at least one of: level (0.0..1.0 or 0..100), delta, or mute")
    with _CAST_LOCK:
        cc = _get_live_cast(device)
        if mute is not None:
            cc.set_volume_muted(bool(mute))
        if level is not None:
            v = float(level)
            if v > 1.0:
                v /= 100.0
            cc.set_volume(max(0.0, min(1.0, v)))
        elif delta is not None:
            cur = cc.status.volume_level if cc.status else 0.5
            d = float(delta)
            if abs(d) > 1.0:
                d /= 100.0
            cc.set_volume(max(0.0, min(1.0, cur + d)))
        time.sleep(0.35)
        return json.dumps(_extract_rich_status(cc), indent=2)


def tool_cast_playback(args: dict[str, Any]) -> str:
    device = str(args["device"])
    action = str(args["action"]).strip().lower()
    with _CAST_LOCK:
        cc = _get_live_cast(device)
        mc = cc.media_controller
        if action == "play":
            mc.play()
        elif action == "pause":
            mc.pause()
        elif action == "stop":
            mc.stop()
        elif action == "rewind":
            mc.rewind()
        elif action == "skip":
            mc.skip()
        elif action == "seek":
            mc.seek(float(args["position_sec"]))
        elif action == "playback_rate":
            mc.set_playback_rate(float(args["rate"]))
        elif action == "quit_app":
            cc.quit_app()
            _LOCAL_QUEUES.pop(_cast_key(cc), None)
        else:
            raise ValueError(f"Unknown action {action!r}")
        time.sleep(0.4)
        return json.dumps({"action": action, "status": _extract_rich_status(cc)}, indent=2)


def tool_cast_play_media(args: dict[str, Any]) -> str:
    device = str(args["device"])
    enqueue = bool(args.get("enqueue", False))
    track = _resolve_item(args)
    with _CAST_LOCK:
        cc = _get_live_cast(device)
        mc = cc.media_controller
        meta: dict[str, Any] = {"metadataType": 3}
        if track.get("title"):
            meta["title"] = track["title"]
        if track.get("artist"):
            meta["artist"] = track["artist"]
        if track.get("album"):
            meta["albumName"] = track["album"]
        if track.get("subtitle"):
            meta["subtitle"] = track["subtitle"]
        mc.play_media(
            track["url"],
            track["content_type"],
            title=track.get("title"),
            thumb=track.get("thumb"),
            current_time=float(args.get("current_time", 0)),
            autoplay=bool(args.get("autoplay", True)),
            metadata=meta,
            enqueue=enqueue,
        )
        if not enqueue:
            mc.block_until_active(timeout=12.0)
            _LOCAL_QUEUES[_cast_key(cc)] = [track]
        else:
            _LOCAL_QUEUES.setdefault(_cast_key(cc), []).append(track)
        time.sleep(0.4)
        return json.dumps({"enqueued": enqueue, "track": track, "status": _extract_rich_status(cc)}, indent=2)


def tool_cast_play_song(args: dict[str, Any]) -> str:
    query = str(args["query"]).strip()
    if not query:
        raise ValueError("query must not be empty")
    resolve_only = bool(args.get("resolve_only", False))
    enqueue = bool(args.get("enqueue", False))
    track = _resolve_ytm_song(query)
    if resolve_only:
        return json.dumps(track, indent=2)
    device = str(args.get("device") or "").strip()
    if not device:
        raise ValueError("device is required unless resolve_only=true")
    with _CAST_LOCK:
        cc = _get_live_cast(device)
        mc = cc.media_controller
        meta: dict[str, Any] = {"metadataType": 3, "title": track["title"]}
        if track.get("artist"):
            meta["artist"] = track["artist"]
        if track.get("album"):
            meta["albumName"] = track["album"]
        mc.play_media(
            track["url"],
            track["content_type"],
            title=track["title"],
            thumb=track.get("thumb"),
            metadata=meta,
            enqueue=enqueue,
        )
        if not enqueue:
            mc.block_until_active(timeout=12.0)
            _LOCAL_QUEUES[_cast_key(cc)] = [track]
        else:
            _LOCAL_QUEUES.setdefault(_cast_key(cc), []).append(track)
        time.sleep(0.4)
        return json.dumps({"enqueued": enqueue, "track": track, "status": _extract_rich_status(cc)}, indent=2)


def tool_cast_queue_load(args: dict[str, Any]) -> str:
    device = str(args["device"])
    start_index = max(0, int(args.get("start_index", 0)))
    repeat_mode = str(args.get("repeat_mode", "REPEAT_OFF")).upper()
    max_items = min(30, max(1, int(args.get("max_items", 15))))

    tracks: list[dict[str, Any]] = []
    if args.get("playlist_url"):
        tracks.extend(_resolve_playlist_url(str(args["playlist_url"]), max_items=max_items))
    for spec in (args.get("items") or []):
        tracks.append(_resolve_item(spec))
    if not tracks:
        raise ValueError("Provide items (list of {url} or {query}) and/or playlist_url")
    if start_index >= len(tracks):
        start_index = 0

    queue_items = [_build_queue_item(t) for t in tracks]
    with _CAST_LOCK:
        cc = _get_live_cast(device)
        _ensure_default_receiver(cc)
        mc = cc.media_controller
        mc.send_message({
            "type": "QUEUE_LOAD",
            "items": queue_items,
            "startIndex": start_index,
            "repeatMode": repeat_mode,
        })
        time.sleep(1.0)
        try:
            mc.update_status()
            time.sleep(0.4)
        except Exception:
            pass
        _LOCAL_QUEUES[_cast_key(cc)] = tracks
        return json.dumps({
            "loaded_count": len(tracks),
            "start_index": start_index,
            "repeat_mode": repeat_mode,
            "tracks": [{"index": i, "title": t.get("title"), "artist": t.get("artist"), "url": t["url"]} for i, t in enumerate(tracks)],
            "status": _extract_rich_status(cc),
        }, indent=2)


def tool_cast_queue_add(args: dict[str, Any]) -> str:
    device = str(args["device"])
    max_items = min(30, max(1, int(args.get("max_items", 15))))
    tracks: list[dict[str, Any]] = []
    if args.get("playlist_url"):
        tracks.extend(_resolve_playlist_url(str(args["playlist_url"]), max_items=max_items))
    for spec in (args.get("items") or []):
        tracks.append(_resolve_item(spec))
    if not tracks:
        raise ValueError("Provide items (list of {url} or {query}) and/or playlist_url")

    with _CAST_LOCK:
        cc = _get_live_cast(device)
        mc = cc.media_controller
        try:
            mc.update_status()
            time.sleep(0.25)
        except Exception:
            pass
        session_id = mc.status.media_session_id if mc.status else None
        if not session_id:
            return tool_cast_queue_load({
                "device": device,
                "items": [
                    {
                        "url": t["url"],
                        "title": t.get("title"),
                        "artist": t.get("artist"),
                        "album": t.get("album"),
                        "thumb": t.get("thumb"),
                        "content_type": t["content_type"],
                    }
                    for t in tracks
                ],
            })

        msg: dict[str, Any] = {
            "type": "QUEUE_INSERT",
            "mediaSessionId": session_id,
            "items": [_build_queue_item(t) for t in tracks],
        }
        if args.get("insert_before_item_id") is not None:
            msg["insertBefore"] = int(args["insert_before_item_id"])
        mc.send_message(msg)
        _LOCAL_QUEUES.setdefault(_cast_key(cc), []).extend(tracks)
        time.sleep(0.5)
        try:
            mc.update_status()
            time.sleep(0.3)
        except Exception:
            pass
        return json.dumps({
            "added_count": len(tracks),
            "tracks": [{"title": t.get("title"), "artist": t.get("artist")} for t in tracks],
            "status": _extract_rich_status(cc),
        }, indent=2)


def _format_cast_queue_item(item: dict[str, Any], current_id: Any, loading_id: Any, preloaded_id: Any) -> dict[str, Any]:
    media = item.get("media") or {}
    meta = media.get("metadata") or {}
    iid = item.get("itemId")
    return {
        "item_id": iid,
        "is_current": iid is not None and iid == current_id,
        "is_loading": iid is not None and iid == loading_id,
        "is_preloaded": iid is not None and iid == preloaded_id,
        "title": meta.get("title"),
        "artist": meta.get("artist"),
        "album": meta.get("albumName"),
        "duration_sec": media.get("duration"),
        "content_id": media.get("contentId"),
        "content_type": media.get("contentType"),
        "images": meta.get("images") or [],
    }


def tool_cast_queue_list(args: dict[str, Any]) -> str:
    device = str(args["device"])
    with _CAST_LOCK:
        cc = _get_live_cast(device)
        key = _cast_key(cc)
        mc = cc.media_controller
        try:
            mc.update_status()
            time.sleep(0.35)
        except Exception:
            pass

        raw = _RAW_MEDIA_STATE.get(key, {})
        raw_ms = raw.get("media_status") or {}
        current_id = raw_ms.get("currentItemId")
        loading_id = raw_ms.get("loadingItemId")
        preloaded_id = raw_ms.get("preloadedItemId")
        repeat_mode = raw_ms.get("repeatMode")
        session_id = mc.status.media_session_id if mc.status else raw_ms.get("mediaSessionId")

        live_items: list[dict[str, Any]] = []
        source = "none"

        # 1. Try Cast v2 QUEUE_GET_ITEM_IDS -> QUEUE_GET_ITEMS directly from receiver
        if session_id is not None:
            evs = _QUEUE_EVENTS.setdefault(key, {"ids": threading.Event(), "items": threading.Event()})
            evs["ids"].clear()
            raw.pop("queue_item_ids", None)
            try:
                mc.send_message({"type": "QUEUE_GET_ITEM_IDS", "mediaSessionId": session_id})
                if evs["ids"].wait(timeout=2.0):
                    item_ids = raw.get("queue_item_ids") or []
                    if item_ids:
                        evs["items"].clear()
                        raw.pop("queue_items", None)
                        mc.send_message({
                            "type": "QUEUE_GET_ITEMS",
                            "mediaSessionId": session_id,
                            "itemIds": item_ids[:50],
                        })
                        if evs["items"].wait(timeout=2.5):
                            q_items = raw.get("queue_items") or []
                            if q_items:
                                live_items = [
                                    _format_cast_queue_item(it, current_id, loading_id, preloaded_id)
                                    for it in q_items
                                ]
                                source = "receiver_queue_get_items"
            except Exception:
                pass

        # 2. Fallback to MEDIA_STATUS items array
        if not live_items and raw_ms.get("items"):
            live_items = [
                _format_cast_queue_item(it, current_id, loading_id, preloaded_id)
                for it in raw_ms["items"]
            ]
            source = "receiver_media_status"

        # 3. Fallback to locally tracked queue (if queued by this MCP server)
        if not live_items and _LOCAL_QUEUES.get(key):
            live_items = [
                {
                    "index": i,
                    "title": t.get("title"),
                    "artist": t.get("artist"),
                    "album": t.get("album"),
                    "content_id": t.get("url"),
                }
                for i, t in enumerate(_LOCAL_QUEUES[key])
            ]
            source = "local_tracked_queue"

        return json.dumps({
            "device": cc.cast_info.friendly_name,
            "app": cc.status.display_name if cc.status else None,
            "media_session_id": session_id,
            "current_item_id": current_id,
            "repeat_mode": repeat_mode,
            "source": source,
            "count": len(live_items),
            "items": live_items,
            "note": (
                None if live_items else
                "No queue items returned. Some third-party Cast apps (e.g. Spotify/YouTube TV) do not expose their internal queue over Cast v2."
            ),
        }, indent=2)


def tool_cast_queue_control(args: dict[str, Any]) -> str:
    device = str(args["device"])
    action = str(args["action"]).strip().lower()
    with _CAST_LOCK:
        cc = _get_live_cast(device)
        mc = cc.media_controller
        try:
            mc.update_status()
            time.sleep(0.25)
        except Exception:
            pass
        session_id = mc.status.media_session_id if mc.status else None

        if action == "next":
            mc.queue_next()
        elif action == "prev":
            mc.queue_prev()
        elif action == "jump":
            if session_id is None:
                raise ValueError("No active media session")
            msg: dict[str, Any] = {"type": "QUEUE_UPDATE", "mediaSessionId": session_id}
            if args.get("item_id") is not None:
                msg["currentItemId"] = int(args["item_id"])
            elif args.get("delta") is not None:
                msg["jump"] = int(args["delta"])
            else:
                raise ValueError("jump requires item_id or delta")
            mc.send_message(msg)
        elif action == "repeat":
            if session_id is None:
                raise ValueError("No active media session")
            mode = str(args.get("repeat_mode") or "REPEAT_OFF").upper()
            if mode not in ("REPEAT_OFF", "REPEAT_ALL", "REPEAT_SINGLE", "REPEAT_ALL_AND_SHUFFLE"):
                raise ValueError("repeat_mode must be REPEAT_OFF, REPEAT_ALL, REPEAT_SINGLE, or REPEAT_ALL_AND_SHUFFLE")
            mc.send_message({"type": "QUEUE_UPDATE", "mediaSessionId": session_id, "repeatMode": mode})
        elif action == "remove":
            if session_id is None:
                raise ValueError("No active media session")
            item_ids = [int(x) for x in (args.get("item_ids") or [])]
            if not item_ids:
                raise ValueError("remove requires item_ids (list of integer item IDs from cast_queue_list)")
            mc.send_message({"type": "QUEUE_REMOVE", "mediaSessionId": session_id, "itemIds": item_ids})
        elif action == "reorder":
            if session_id is None:
                raise ValueError("No active media session")
            item_ids = [int(x) for x in (args.get("item_ids") or [])]
            if not item_ids:
                raise ValueError("reorder requires item_ids")
            msg = {"type": "QUEUE_REORDER", "mediaSessionId": session_id, "itemIds": item_ids}
            if args.get("insert_before_item_id") is not None:
                msg["insertBefore"] = int(args["insert_before_item_id"])
            mc.send_message(msg)
        else:
            raise ValueError(f"Unknown queue action {action!r}")

        time.sleep(0.5)
        try:
            mc.update_status()
            time.sleep(0.3)
        except Exception:
            pass
        return json.dumps({"action": action, "status": _extract_rich_status(cc)}, indent=2)


def tool_cast_search_music(args: dict[str, Any]) -> str:
    query = str(args["query"]).strip()
    if not query:
        raise ValueError("query is required")
    filt = str(args.get("filter") or "songs").strip().lower()
    limit = min(15, max(1, int(args.get("limit", 5))))
    from ytmusicapi import YTMusic
    yt = YTMusic()
    raw = yt.search(query, filter=filt if filt in ("songs", "videos", "albums", "playlists") else "songs", limit=limit)
    out = []
    for r in raw[:limit]:
        artists = ", ".join(a.get("name", "") for a in (r.get("artists") or []) if a.get("name"))
        vid = r.get("videoId")
        bid = r.get("browseId")
        item: dict[str, Any] = {
            "title": r.get("title"),
            "type": r.get("resultType"),
            "artists": artists or None,
            "album": (r.get("album") or {}).get("name") if isinstance(r.get("album"), dict) else None,
            "duration": r.get("duration"),
        }
        if vid:
            item["video_id"] = vid
            item["url"] = f"https://music.youtube.com/watch?v={vid}"
        elif bid:
            item["browse_id"] = bid
            if bid.startswith("VL"):
                item["playlist_url"] = f"https://music.youtube.com/playlist?list={bid[2:]}"
        out.append(item)
    return json.dumps({"query": query, "filter": filt, "results": out}, indent=2)


TOOLS = [
    {
        "name": "cast_list",
        "description": "Discover all Google Cast devices and speaker groups across LAN and IoT subnets.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "timeout": {"type": "number", "description": "Discovery timeout in seconds (default 4, max 10)"},
            },
        },
        "fn": tool_cast_list,
    },
    {
        "name": "cast_status",
        "description": "Get rich device & media info for a Cast device or speaker group: volume, mute, active app, title/artist/album/artwork, duration/position/progress, playback rate, subtitles, repeat mode, and queue capabilities.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "device": {"type": "string", "description": "Device friendly name (exact or substring, e.g. Kitchen hub) or IP"},
            },
            "required": ["device"],
        },
        "fn": tool_cast_status,
    },
    {
        "name": "cast_volume",
        "description": "Set volume (0.0-1.0 or 0-100), adjust relative volume (delta), or mute/unmute a Cast device or group.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "device": {"type": "string"},
                "level": {"type": "number", "description": "Target volume (0.0..1.0 or 0..100)"},
                "delta": {"type": "number", "description": "Relative volume change (e.g. +0.1 or -10)"},
                "mute": {"type": "boolean"},
            },
            "required": ["device"],
        },
        "fn": tool_cast_volume,
    },
    {
        "name": "cast_playback",
        "description": "Control media playback on a Cast device (play, pause, stop, rewind, skip, seek, playback_rate, quit_app).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "device": {"type": "string"},
                "action": {"type": "string", "enum": ["play", "pause", "stop", "rewind", "skip", "seek", "playback_rate", "quit_app"]},
                "position_sec": {"type": "number", "description": "Target position in seconds (for action=seek)"},
                "rate": {"type": "number", "description": "Playback speed 0.5..2.0 (for action=playback_rate)"},
            },
            "required": ["device", "action"],
        },
        "fn": tool_cast_playback,
    },
    {
        "name": "cast_play_media",
        "description": "Play (or enqueue) an HTTP/HTTPS audio/video URL or YouTube URL on a Cast device or speaker group with rich metadata.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "device": {"type": "string"},
                "url": {"type": "string", "description": "HTTP/HTTPS media URL or YouTube watch URL"},
                "content_type": {"type": "string", "description": "MIME type (auto-detected if omitted)"},
                "title": {"type": "string"},
                "artist": {"type": "string"},
                "album": {"type": "string"},
                "subtitle": {"type": "string"},
                "thumb": {"type": "string", "description": "Artwork/thumbnail URL"},
                "current_time": {"type": "number", "description": "Start position in seconds"},
                "autoplay": {"type": "boolean"},
                "enqueue": {"type": "boolean", "description": "If true, append to the active queue instead of replacing playback"},
            },
            "required": ["device", "url"],
        },
        "fn": tool_cast_play_media,
    },
    {
        "name": "cast_play_song",
        "description": "Search YouTube Music for a song and play (or enqueue) it on a Cast device or speaker group.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "Song name and/or artist"},
                "device": {"type": "string", "description": "Device friendly name or IP (optional if resolve_only=true)"},
                "enqueue": {"type": "boolean", "description": "Append to active queue instead of replacing playback"},
                "resolve_only": {"type": "boolean", "description": "Only search & cache the track without casting"},
            },
            "required": ["query"],
        },
        "fn": tool_cast_play_song,
    },
    {
        "name": "cast_search_music",
        "description": "Search YouTube Music for songs, videos, albums, or playlists (returns titles, artists, durations, and URLs ready to play or queue).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "query": {"type": "string"},
                "filter": {"type": "string", "enum": ["songs", "videos", "albums", "playlists"], "description": "Default: songs"},
                "limit": {"type": "integer", "description": "Max results (1-15, default 5)"},
            },
            "required": ["query"],
        },
        "fn": tool_cast_search_music,
    },
    {
        "name": "cast_queue_load",
        "description": "Load a playlist/queue of tracks onto a Cast device or speaker group (supports YouTube/YTM playlist URLs, song search queries, and direct media URLs).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "device": {"type": "string"},
                "playlist_url": {"type": "string", "description": "Optional YouTube / YouTube Music playlist URL"},
                "items": {
                    "type": "array",
                    "description": "List of tracks: each object has either {query: song name} or {url: http..., title?, artist?, album?, thumb?, content_type?}",
                    "items": {"type": "object"},
                },
                "start_index": {"type": "integer", "description": "Index to start playing at (default 0)"},
                "repeat_mode": {"type": "string", "enum": ["REPEAT_OFF", "REPEAT_ALL", "REPEAT_SINGLE", "REPEAT_ALL_AND_SHUFFLE"]},
                "max_items": {"type": "integer", "description": "Max items to pull from playlist_url (default 15, max 30)"},
            },
            "required": ["device"],
        },
        "fn": tool_cast_queue_load,
    },
    {
        "name": "cast_queue_add",
        "description": "Append one or more tracks (or a YouTube playlist URL) to the active queue on a Cast device or speaker group.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "device": {"type": "string"},
                "playlist_url": {"type": "string"},
                "items": {
                    "type": "array",
                    "description": "List of tracks ({query} or {url, title?, artist?, ...})",
                    "items": {"type": "object"},
                },
                "insert_before_item_id": {"type": "integer", "description": "Optional queue item_id to insert before"},
                "max_items": {"type": "integer"},
            },
            "required": ["device"],
        },
        "fn": tool_cast_queue_add,
    },
    {
        "name": "cast_queue_list",
        "description": "List the current playlist/queue on a Cast device or speaker group (queries live Cast v2 QUEUE_GET_ITEM_IDS / QUEUE_GET_ITEMS, with MEDIA_STATUS and local queue fallback).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "device": {"type": "string"},
            },
            "required": ["device"],
        },
        "fn": tool_cast_queue_list,
    },
    {
        "name": "cast_queue_control",
        "description": "Control the active Cast queue: next, prev, jump (by item_id or delta), repeat (set repeat_mode), remove (item_ids), or reorder (item_ids).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "device": {"type": "string"},
                "action": {"type": "string", "enum": ["next", "prev", "jump", "repeat", "remove", "reorder"]},
                "item_id": {"type": "integer", "description": "Target item_id (for action=jump)"},
                "delta": {"type": "integer", "description": "Relative jump offset e.g. +2 or -1 (for action=jump)"},
                "repeat_mode": {"type": "string", "enum": ["REPEAT_OFF", "REPEAT_ALL", "REPEAT_SINGLE", "REPEAT_ALL_AND_SHUFFLE"]},
                "item_ids": {"type": "array", "items": {"type": "integer"}, "description": "Queue item IDs (for remove/reorder)"},
                "insert_before_item_id": {"type": "integer", "description": "Target position (for reorder)"},
            },
            "required": ["device", "action"],
        },
        "fn": tool_cast_queue_control,
    },
]

TOOL_MAP = {t["name"]: t for t in TOOLS}


# ---- Stdio JSON-RPC 2.0 MCP Server loop ----

def _send(obj: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(obj, separators=(",", ":")) + "\n")
    sys.stdout.flush()


def _handle_request(req: dict[str, Any]) -> None:
    req_id = req.get("id")
    method = req.get("method")
    params = req.get("params") or {}

    if method == "notifications/initialized" or req_id is None:
        return

    try:
        if method == "initialize":
            _send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": PROTOCOL_VERSION,
                    "capabilities": {"tools": {}},
                    "serverInfo": SERVER_INFO,
                },
            })
        elif method == "ping":
            _send({"jsonrpc": "2.0", "id": req_id, "result": {}})
        elif method == "tools/list":
            _send({
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "tools": [
                        {
                            "name": t["name"],
                            "description": t["description"],
                            "inputSchema": t["inputSchema"],
                        }
                        for t in TOOLS
                    ]
                },
            })
        elif method == "tools/call":
            name = params.get("name")
            arguments = params.get("arguments") or {}
            tool = TOOL_MAP.get(name)
            if not tool:
                _send({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32601, "message": f"Unknown tool: {name}"},
                })
                return
            try:
                out = tool["fn"](arguments)
                _send({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": out if isinstance(out, str) else json.dumps(out, indent=2)}],
                        "isError": False,
                    },
                })
            except Exception as e:
                _send({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": f"Error: {type(e).__name__}: {e}"}],
                        "isError": True,
                    },
                })
        else:
            _send({
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32601, "message": f"Method not found: {method}"},
            })
    except Exception as e:
        _send({
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32603, "message": str(e)},
        })


def main() -> None:
    try:
        _ensure_media_server()
    except OSError:
        pass
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        try:
            req = json.loads(line)
        except json.JSONDecodeError:
            continue
        _handle_request(req)


if __name__ == "__main__":
    main()
