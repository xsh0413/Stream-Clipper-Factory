"""
Real-time danmaku collector for Bilibili live streams via WebSocket.

Bilibili live danmaku WebSocket protocol:
  - Resolve the current room and obtain its WebSocket host and token before connecting.
  - Binary frame format: 16-byte header + payload
    Header: total_len(4B) header_len(2B) proto_ver(2B) op(4B) seq_id(4B)
  - Operations: 2=HEARTBEAT, 3=HEARTBEAT_REPLY, 5=SEND_MSG_REPLY, 7=AUTH, 8=AUTH_REPLY
  - Protocol versions: 0/1=raw JSON, 2=zlib-compressed
"""

import asyncio
import hashlib
import json
import logging
import struct
import time
import threading
import zlib
from typing import Iterator, List, Optional
from urllib.parse import urlencode

import httpx
import websockets
from websockets.exceptions import WebSocketException

from .models import DanmakuComment
from ..logging import console


logger = logging.getLogger(__name__)
_HOME_URL = "https://www.bilibili.com/"
_NAV_URL = "https://api.bilibili.com/x/web-interface/nav"
_ROOM_URL = "https://api.live.bilibili.com/room/v1/Room/get_info"
_SERVER_URL = "https://api.live.bilibili.com/xlive/web-room/v1/index/getDanmuInfo"
_USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)
# Bilibili's WBI key permutation, as used by blivedm (MIT, xfgryujk/blivedm).
_WBI_ORDER = (
    46, 47, 18, 2, 53, 8, 23, 32, 15, 50, 10, 31, 58, 3, 45, 35,
    27, 43, 5, 49, 33, 9, 42, 19, 29, 28, 14, 39, 12, 38, 41, 13,
)
_HEADER_FMT = ">IHHII"  # total_len, header_len, proto_ver, op, seq_id
_HEADER_LEN = struct.calcsize(_HEADER_FMT)  # == 16


def _pack(data: dict, op: int, seq: int = 1) -> bytes:
    body = json.dumps(data, ensure_ascii=False).encode("utf-8")
    header = struct.pack(_HEADER_FMT, _HEADER_LEN + len(body), _HEADER_LEN, 1, op, seq)
    return header + body


def _unpack_frames(data: bytes) -> Iterator[tuple[int, bytes]]:
    """Yield frames from a message, including nested compressed business frames."""
    offset = 0
    while offset + _HEADER_LEN <= len(data):
        total_len, header_len, proto_ver, op, _ = struct.unpack_from(_HEADER_FMT, data, offset)
        if not _HEADER_LEN <= header_len <= total_len <= len(data) - offset:
            return
        body = data[offset + header_len : offset + total_len]
        offset += total_len
        if op == 5 and proto_ver == 2:
            yield from _unpack_frames(zlib.decompress(body))
        elif proto_ver in (0, 1):
            yield op, body


async def _request_json(client: httpx.AsyncClient, url: str, **kwargs) -> dict:
    response = await client.get(url, **kwargs)
    response.raise_for_status()
    return response.json()


async def _resolve_connection(client: httpx.AsyncClient, room_id: int) -> tuple[int, str, list[str], str]:
    room_response = await _request_json(client, _ROOM_URL, params={"room_id": room_id})
    if room_response.get("code") != 0:
        raise RuntimeError(f"查询直播间失败（B 站代码 {room_response.get('code')}）")
    room_id = int(room_response["data"]["room_id"])

    home = await client.get(_HOME_URL)
    home.raise_for_status()
    buvid = client.cookies.get("buvid3", "")
    nav = await _request_json(client, _NAV_URL)
    # The navigation response also includes WBI keys for logged-out users.
    wbi = (nav.get("data") or {}).get("wbi_img") or {}
    raw_key = "".join(wbi.get(name, "").rsplit("/", 1)[-1].split(".")[0] for name in ("img_url", "sub_url"))
    if len(raw_key) <= max(_WBI_ORDER):
        raise RuntimeError("B 站未返回弹幕连接所需的 WBI 密钥")
    key = "".join(raw_key[index] for index in _WBI_ORDER)
    params = {"id": room_id, "type": 0, "wts": int(time.time())}
    params["w_rid"] = hashlib.md5((urlencode(sorted(params.items())) + key).encode()).hexdigest()
    server = await _request_json(client, _SERVER_URL, params=params)
    if server.get("code") != 0:
        raise RuntimeError(f"获取弹幕连接信息失败（B 站代码 {server.get('code')}）")
    data = server.get("data") or {}
    urls = [f"wss://{host['host']}:{host['wss_port']}/sub" for host in data.get("host_list", [])
            if host["host"].endswith(".chat.bilibili.com")]
    if not urls or not data.get("token"):
        raise RuntimeError("B 站没有返回可用的弹幕服务器和令牌")
    return room_id, buvid, urls, data["token"]


class BilibiliLiveCollector:
    """
    Collect danmaku from a Bilibili live room in a background thread.

    ``_lock`` guards collected comments and the capture task's lifecycle.

    Usage::

        collector = BilibiliLiveCollector(room_id=12345)
        collector.start()
        # ... do other work ...
        collector.stop()
        comments = collector.get_comments()
    """

    def __init__(self, room_id: int):
        self.room_id = room_id
        self._comments: List[DanmakuComment] = []
        self._lock = threading.Lock()
        self._running = False
        self._start_time: float = 0.0
        self._thread: Optional[threading.Thread] = None
        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._task: Optional[asyncio.Task[None]] = None
        self._error: Optional[Exception] = None  # surfaced from background thread
        self._auth_count = 0
        self._heartbeat_count = 0
        self._connection_error: Optional[str] = None

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def start(self) -> None:
        with self._lock:
            if self._thread and self._thread.is_alive():
                return
            self._running = True
            self._error = None
            self._auth_count = self._heartbeat_count = 0
            self._connection_error = None
            self._start_time = time.monotonic()
            self._thread = threading.Thread(target=self._run_loop, daemon=True)
            self._thread.start()

    def stop(self) -> None:
        with self._lock:
            if self._running:
                self._running = False
                if self._loop is not None and self._task is not None:
                    self._loop.call_soon_threadsafe(self._task.cancel)
            thread = self._thread
        if thread:
            thread.join(timeout=5)

    def get_comments(self) -> List[DanmakuComment]:
        with self._lock:
            return list(self._comments)

    def get_connection_stats(self) -> dict:
        with self._lock:
            return {
                "auth_replies": self._auth_count,
                "heartbeat_replies": self._heartbeat_count,
                "connection_error": self._connection_error,
            }

    def raise_if_error(self) -> None:
        """Re-raise any unhandled error from the background thread."""
        if self._error is not None:
            raise self._error

    # ------------------------------------------------------------------
    # Internal
    # ------------------------------------------------------------------

    def _run_loop(self) -> None:
        try:
            asyncio.run(self._run_capture())
        except asyncio.CancelledError:
            pass
        except Exception as exc:
            # Surface non-cancellation errors so callers can inspect them
            self._error = exc
            console.print(f"[red]LiveCollector error: {exc}[/red]")

    async def _run_capture(self) -> None:
        with self._lock:
            if not self._running:
                return
            self._loop = asyncio.get_running_loop()
            self._task = asyncio.current_task()
        try:
            await self._capture()
        finally:
            with self._lock:
                self._running = False
                self._task = None
                self._loop = None

    async def _capture(self) -> None:
        headers = {"User-Agent": _USER_AGENT, "Referer": f"https://live.bilibili.com/{self.room_id}"}
        retry = 0
        async with httpx.AsyncClient(headers=headers, follow_redirects=True, timeout=8) as client:
            while self._running:
                try:
                    room_id, buvid, urls, token = await _resolve_connection(client, self.room_id)
                    payload = {"uid": 0, "roomid": room_id, "protover": 2, "platform": "web",
                               "type": 2, "buvid": buvid, "key": token}
                    async with websockets.connect(urls[retry % len(urls)], ping_interval=None,
                                                  open_timeout=8, close_timeout=1) as ws:
                        await ws.send(_pack(payload, op=7))
                        await self._receive(ws)
                except (httpx.HTTPError, WebSocketException, OSError,
                        ValueError, KeyError, RuntimeError, zlib.error) as exc:
                    error = str(exc) if isinstance(exc, RuntimeError) else type(exc).__name__
                    with self._lock:
                        changed = error != self._connection_error
                        self._connection_error = error
                    if changed:
                        logger.warning("直播间 %s 弹幕连接中断或失败：%s", self.room_id, error)
                    retry += 1
                    await asyncio.sleep(3)

    async def _receive(self, ws) -> None:
        heartbeat = _pack({}, op=2)
        authenticated = False
        deadline = time.monotonic() + 8
        while self._running:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                if not authenticated:
                    raise RuntimeError("直播弹幕服务器没有返回入房鉴权结果")
                await ws.send(heartbeat)
                deadline = time.monotonic() + 30
                continue
            try:
                raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
            except asyncio.TimeoutError:
                continue
            if not isinstance(raw, bytes):
                continue
            for op, body in _unpack_frames(raw):
                if op == 8:
                    code = json.loads(body).get("code")
                    if code != 0:
                        raise RuntimeError(f"直播弹幕入房鉴权失败（B 站代码 {code}）")
                    authenticated = True
                    with self._lock:
                        self._auth_count += 1
                        self._connection_error = None
                    await ws.send(heartbeat)
                    deadline = time.monotonic() + 30
                elif op == 3 and authenticated:
                    with self._lock:
                        self._heartbeat_count += 1
                elif op == 5 and authenticated:
                    try:
                        message = json.loads(body)
                    except (json.JSONDecodeError, UnicodeDecodeError):
                        continue
                    if isinstance(message, dict):
                        self._handle_message(message)

    def _handle_message(self, msg: dict) -> None:
        cmd = msg.get("cmd", "")
        if isinstance(cmd, str) and cmd.split(":", 1)[0] == "DANMU_MSG":
            info = msg.get("info", [])
            if isinstance(info, list) and len(info) >= 2:
                text = str(info[1])
                user_id = (
                    str(info[2][0])
                    if len(info) > 2 and isinstance(info[2], list) and info[2]
                    else ""
                )
                elapsed = time.monotonic() - self._start_time
                comment = DanmakuComment(
                    time_offset=elapsed,
                    text=text,
                    user_id=user_id,
                    dtype=1,
                )
                with self._lock:
                    self._comments.append(comment)
