import asyncio
import struct
import threading
import zlib

from stream_clipper.danmaku import live_collector


def test_stop_closes_pending_receive_and_keeps_comments(monkeypatch):
    receiving = threading.Event()
    closed = threading.Event()
    sent = []

    async def resolve_connection(client, room_id):
        return 456, "device", ["wss://test.chat.bilibili.com/sub"], "room-token"

    class Connection:
        sent_comment = False

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            await asyncio.sleep(0)
            closed.set()

        async def send(self, data):
            sent.append(data)

        async def recv(self):
            if not self.sent_comment:
                self.sent_comment = True
                message = live_collector._pack({"cmd": "DANMU_MSG:4:0", "info": [[], "好看", []]}, op=5)
                body = zlib.compress(message)
                compressed = struct.pack(">IHHII", 16 + len(body), 16, 2, 5, 1) + body
                return (
                    live_collector._pack({"code": 0}, op=8)
                    + live_collector._pack({}, op=3)
                    + compressed
                )
            receiving.set()
            await asyncio.Future()

    monkeypatch.setattr(live_collector, "_resolve_connection", resolve_connection)
    monkeypatch.setattr(live_collector.websockets, "connect", lambda *args, **kwargs: Connection())
    collector = live_collector.BilibiliLiveCollector(room_id=123)

    collector.start()
    try:
        assert receiving.wait(timeout=3)
    finally:
        collector.stop()

    collector.raise_if_error()
    assert closed.is_set()
    assert [comment.text for comment in collector.get_comments()] == ["好看"]
    assert collector.get_connection_stats() == {"auth_replies": 1, "heartbeat_replies": 1, "connection_error": None}
    assert sent == [
        live_collector._pack({"uid": 0, "roomid": 456, "protover": 2, "platform": "web",
                             "type": 2, "buvid": "device", "key": "room-token"}, op=7),
        live_collector._pack({}, op=2),
    ]
