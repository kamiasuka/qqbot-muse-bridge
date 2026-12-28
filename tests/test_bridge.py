import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from bot import handle_c2c_event
from qqbot_common import (Config, ConfigError, MsgSeq, QQClient, Queue,
                          ReminderState, chunk_text, load_config,
                          next_reminder_time, redact, reminder_slot)
from send_proactive import send_proactive
from send_reply import send_reply


class FakeTransport:
    def __init__(self):
        self.calls = []

    def __call__(self, method, url, headers, body):
        self.calls.append((method, url, headers, body))
        if "getAppAccessToken" in url:
            return {"access_token": "tok-test", "expires_in": 7200}
        return {"id": "sent-1"}


def make_cfg(tmp: Path, **kw) -> Config:
    cfg = Config(app_id="app", app_secret="secret", allowed_openid="owner",
                 base_dir=tmp, **kw)
    return cfg


class ChunkTests(unittest.TestCase):
    def test_byte_and_char_caps(self):
        text = "。".join(["这是一段用于测试分段的中文内容"] * 200)
        chunks = chunk_text(text, max_bytes=1900, max_chars=900)
        self.assertGreater(len(chunks), 1)
        for c in chunks:
            self.assertLessEqual(len(c.encode()), 1900)
            self.assertLessEqual(len(c), 900)

    def test_numbered_prefix_counts_toward_cap(self):
        chunks = chunk_text("段落内容。" * 500, numbered=True)
        self.assertTrue(chunks[0].startswith("（1/"))
        for c in chunks:
            self.assertLessEqual(len(c.encode()), 1900)

    def test_empty(self):
        self.assertEqual(chunk_text("  \n "), [])


class QueueTests(unittest.TestCase):
    def test_enqueue_dedupe_claim_archive(self):
        with tempfile.TemporaryDirectory() as d:
            q = Queue(Path(d) / "queue")
            msg = {"msg_id": "m1", "author_openid": "owner", "content": "hi"}
            self.assertIsNotNone(q.enqueue(msg))
            self.assertIsNone(q.enqueue(msg))  # duplicate msg_id
            claimed = q.claim_next()
            self.assertIsNotNone(claimed)
            self.assertIsNone(q.claim_next())
            done = q.archive(claimed, ok=True)
            self.assertTrue(done.exists() and done.parent.name == "done")


class InboundTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = make_cfg(Path(self.tmp.name))
        self.queue = Queue(Path(self.tmp.name) / "queue")
        self.transport = FakeTransport()
        self.client = QQClient(self.cfg, transport=self.transport)

    def tearDown(self):
        self.tmp.cleanup()

    def ev(self, **kw):
        base = {"msg_id": "m1", "author_openid": "owner", "content": "你好"}
        return {**base, **kw}

    def test_ping_direct_reply_not_queued(self):
        self.assertEqual(handle_c2c_event(self.ev(content="/ping"), self.cfg,
                                          self.queue, self.client), "ping")
        self.assertEqual(self.queue.pending_count(), 0)
        body = self.transport.calls[-1][3]
        self.assertEqual(body["content"], "pong")
        self.assertEqual(body["msg_id"], "m1")

    def test_owner_message_queued_then_duplicate(self):
        self.assertEqual(handle_c2c_event(self.ev(), self.cfg, self.queue, self.client), "queued")
        self.assertEqual(handle_c2c_event(self.ev(), self.cfg, self.queue, self.client), "duplicate")

    def test_stranger_ignored(self):
        self.assertEqual(handle_c2c_event(self.ev(author_openid="stranger"),
                                          self.cfg, self.queue, self.client), "ignored")
        self.assertEqual(self.queue.pending_count(), 0)

    def test_bootstrap_whoami_only(self):
        self.cfg.allowed_openid = ""
        self.assertEqual(handle_c2c_event(self.ev(content="你好"), self.cfg,
                                          self.queue, self.client), "ignored")
        self.assertEqual(handle_c2c_event(self.ev(content="/whoami"), self.cfg,
                                          self.queue, self.client), "whoami")
        self.assertIn("owner", self.transport.calls[-1][3]["content"])


class SendTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = make_cfg(Path(self.tmp.name))
        self.transport = FakeTransport()
        self.client = QQClient(self.cfg, transport=self.transport)

    def tearDown(self):
        self.tmp.cleanup()

    def test_msg_seq_distinct_and_persisted(self):
        seq = MsgSeq(Path(self.tmp.name) / "s.json")
        values = [seq.next() for _ in range(50)]
        self.assertEqual(len(set(values)), 50)
        self.assertNotIn(MsgSeq(Path(self.tmp.name) / "s.json").next(), values)

    def test_proactive_payload_has_no_msg_id(self):
        send_proactive("早安", self.cfg, self.client)
        body = self.transport.calls[-1][3]
        self.assertNotIn("msg_id", body)
        self.assertIn("msg_seq", body)

    def test_wakeup_single_only(self):
        with self.assertRaises(ValueError):
            send_proactive("长" * 5000, self.cfg, self.client, wakeup=True)

    def test_reply_passive_cap_and_archive(self):
        q = Queue(Path(self.tmp.name) / "queue")
        path = q.enqueue({"msg_id": "m9", "author_openid": "owner", "content": "hi"})
        claimed = q.claim_next()
        with self.assertRaises(ValueError):
            send_reply(claimed, "长" * 5000, self.cfg, self.client)
        result = send_reply(claimed, "短回复", self.cfg, self.client)
        self.assertEqual(result["sent"], 1)
        self.assertFalse(claimed.exists())  # archived to done/
        body = self.transport.calls[-1][3]
        self.assertEqual(body["msg_id"], "m9")


class ReminderTests(unittest.TestCase):
    def setUp(self):
        self.cfg = Config(timezone="Asia/Shanghai")  # Mon-Fri 9-11,14-21

    def test_slot_window(self):
        # 2026-12-29 09:00 +08 == 01:00 UTC
        self.assertIsNotNone(reminder_slot(datetime(2026, 12, 29, 1, 0, tzinfo=timezone.utc), self.cfg))
        self.assertIsNone(reminder_slot(datetime(2026, 12, 29, 0, 0, tzinfo=timezone.utc), self.cfg))  # 08:00 local
        self.assertIsNone(reminder_slot(datetime(2026, 12, 29, 1, 30, tzinfo=timezone.utc), self.cfg))
        # lunch break 12:00/13:00 local not due; 14:00 due; 21:00 due; 22:00 not
        self.assertIsNone(reminder_slot(datetime(2026, 12, 29, 4, 0, tzinfo=timezone.utc), self.cfg))
        self.assertIsNone(reminder_slot(datetime(2026, 12, 29, 5, 0, tzinfo=timezone.utc), self.cfg))
        self.assertIsNotNone(reminder_slot(datetime(2026, 12, 29, 6, 0, tzinfo=timezone.utc), self.cfg))
        self.assertIsNotNone(reminder_slot(datetime(2026, 12, 29, 13, 0, tzinfo=timezone.utc), self.cfg))
        self.assertIsNone(reminder_slot(datetime(2026, 12, 29, 14, 0, tzinfo=timezone.utc), self.cfg))
        # Saturday 2027-01-02 09:00 local not due
        self.assertIsNone(reminder_slot(datetime(2027, 1, 2, 1, 0, tzinfo=timezone.utc), self.cfg))

    def test_next_and_dedupe(self):
        nxt = next_reminder_time(datetime(2026, 12, 29, 0, 30, tzinfo=timezone.utc), self.cfg)
        self.assertEqual((nxt.hour, nxt.minute), (9, 0))
        with tempfile.TemporaryDirectory() as d:
            state = ReminderState(Path(d) / "r.json")
            now = datetime(2026, 12, 29, 1, 0, tzinfo=timezone.utc)
            slot = state.due(now, self.cfg)
            self.assertIsNotNone(slot)
            state.mark(slot)
            self.assertIsNone(state.due(now, self.cfg))


class ConfigTests(unittest.TestCase):
    def test_env_must_be_0600(self):
        with tempfile.TemporaryDirectory() as d:
            env = Path(d) / ".env"
            env.write_text("QQ_BOT_APP_ID=a\nQQ_BOT_APP_SECRET=s\n")
            os.chmod(env, 0o644)
            with self.assertRaises(ConfigError):
                load_config(env)
            os.chmod(env, 0o600)
            cfg = load_config(env)
            self.assertEqual(cfg.app_id, "a")

    def test_redact(self):
        out = redact("clientSecret=abc123 via http://user:pass@hatch-egress-proxy:3128")
        self.assertNotIn("abc123", out)
        self.assertNotIn("pass", out)


if __name__ == "__main__":
    unittest.main()
