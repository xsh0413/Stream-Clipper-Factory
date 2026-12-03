import asyncio
import threading

from stream_clipper.danmaku import live_collector


def test_stop_closes_pending_receive_and_keeps_comments(monkeypatch):
    receiving = threading.Event()
    closed = threading.Event()

    class Connection:
        sent_comment = False

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_):
            await asyncio.sleep(0)
            closed.set()

        async def send(self, data):
            pass

        async def recv(self):
            if not self.sent_comment:
                self.sent_comment = True
                return live_collector._pack({"cmd": "DANMU_MSG", "info": [[], "好看"]}, op=5)
            receiving.set()
            await asyncio.Future()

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
