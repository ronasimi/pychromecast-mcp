# pychromecast-mcp

A lightweight stdio **Model Context Protocol (MCP)** server for Google Cast / Chromecast devices and speaker groups, powered by `pychromecast`, `ytmusicapi`, and `yt-dlp`.

## Features

* **Cross-subnet discovery (`cast_list`)** — discovers Cast devices and speaker groups via mDNS/Zeroconf (works across LAN & IoT VLANs with Avahi reflection).
* **Rich media info (`cast_status`)** — returns device details, volume/mute, active app, title/artist/album/artwork, duration/position/progress %, playback rate, subtitle tracks, repeat mode, and queue capabilities.
* **Playlist & queue management** — full Cast v2 queue support:
  * `cast_queue_load` — load a playlist of tracks (direct URLs, YouTube Music search queries, or YouTube/YTM playlist URLs) with `start_index` and `repeat_mode`.
  * `cast_queue_add` — append tracks or a playlist URL to the active queue (`QUEUE_INSERT`).
  * `cast_queue_list` — list the live queue via Cast v2 `QUEUE_GET_ITEM_IDS` / `QUEUE_GET_ITEMS` (with `MEDIA_STATUS` and local-queue fallbacks).
  * `cast_queue_control` — `next`, `prev`, `jump` (`item_id` or `delta`), `repeat` (`REPEAT_OFF`, `REPEAT_ALL`, `REPEAT_SINGLE`, `REPEAT_ALL_AND_SHUFFLE`), `remove`, and `reorder`.
* **Playback, volume & YouTube Music** — `cast_playback`, `cast_volume`, `cast_play_media`, `cast_play_song` (with `enqueue` support and local HTTP range server + `ffmpeg` faststart remuxing for DASH M4A), and `cast_search_music`.

## Requirements

* Python 3.10+
* `ffmpeg` (optional, recommended for remuxing fragmented DASH `.m4a` tracks so Chromecasts play full tracks cleanly)

## Installation

```bash
uv venv
uv pip install -e .
```

## Configuration (Environment Variables)

| Variable | Default | Description |
| --- | --- | --- |
| `CAST_ADVERTISE_IP` | `127.0.0.1` | LAN IP of the host running this server (used for local HTTP media URLs streamed to Cast devices) |
| `CAST_MEDIA_PORT` | `8942` | Port for the built-in Range-capable HTTP media cache server |
| `CAST_MEDIA_CACHE` | `/tmp/sleipnir-cast-cache` | Directory for cached audio files (auto-pruned at 250 MiB) |
| `CAST_YTDLP_BIN` | `yt-dlp` (from `PATH`) | Path to the `yt-dlp` binary |

## MCP Client Configuration

```json
{
  "mcpServers": {
    "cast": {
      "command": "/path/to/.venv/bin/python",
      "args": ["/path/to/cast_mcp_server.py"],
      "env": {
        "CAST_ADVERTISE_IP": "192.168.1.102",
        "CAST_MEDIA_PORT": "8942"
      }
    }
  }
}
```
