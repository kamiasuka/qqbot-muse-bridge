"""Inbound QQ C2C bridge: gateway events -> local queue. Private chat only.

The bot itself never generates replies (except /ping and /whoami). A Muse
hook watches queue/pending and wakes Muse, which answers via send_reply.py.
Fixed hourly reminders are sent by this process directly (no Muse wake-up).

Run modes:
  python3 bot.py --dry-run   # validate config/permissions, no network
  python3 bot.py             # connect gateway via aiohttp + proxy env
"""
from __future__ import annotations

import argparse
import logging
import sys
import threading
import time
from datetime import datetime, timezone

from qqbot_common import (Config, History, QQClient, Queue, ReminderState,
                          load_config, redact)

log = logging.getLogger("qqbot")


def handle_c2c_event(event: dict, cfg: Config, queue: Queue, client: QQClient) -> str:
    """Pure inbound logic (unit-tested offline).

    event: {msg_id, author_openid, content, timestamp}
    Returns one of: ping / whoami / ignored / duplicate / queued.
    """
    openid = str(event.get("author_openid") or "")
    content = str(event.get("content") or "").strip()
    msg_id = str(event.get("msg_id") or "")
    if not openid or not msg_id:
        return "ignored"

    if content == "/ping":
        client.send_c2c(openid, "pong", msg_id=msg_id)
        return "ping"

    if not cfg.allowed_openid:
        # Bootstrap: nobody is allowlisted yet. Only reveal the sender their
        # own openid so the owner can fill QQ_ALLOWED_OPENID. Queue nothing.
        if content == "/whoami":
            client.send_c2c(openid, f"你的 openid 是：{openid}", msg_id=msg_id)
            return "whoami"
        return "ignored"

    if openid != cfg.allowed_openid:
        log.info("ignored non-allowlisted sender prefix=%s len=%d", openid[:4], len(openid))
        if content == "/whoami":
            client.send_c2c(openid, f"你的 openid 是：{openid}", msg_id=msg_id)
            return "whoami"
        return "ignored"

    attachments = []
    for a in event.get("attachments") or []:
        if isinstance(a, dict):
            attachments.append({k: a.get(k) for k in
                ("url", "content_type", "filename", "size", "voice_wav_url", "width", "height")
                if a.get(k) is not None})
    if not content and attachments:
        kinds = ",".join(str(a.get("content_type", "file")) for a in attachments)
        content = f"[附件消息: {kinds}]"
    path = queue.enqueue({
        "type": "c2c",
        "msg_id": msg_id,
        "author_openid": openid,
        "content": content,
        "attachments": attachments,
        "timestamp": event.get("timestamp") or datetime.now(timezone.utc).isoformat(),
        "enqueued_at": time.time(),
    })
    if path:
        History(cfg.base_dir / "state" / "history.jsonl").append("user", content)
    return "queued" if path else "duplicate"


def reminder_loop(cfg: Config, client: QQClient, stop: threading.Event,
                  state: ReminderState | None = None) -> None:
    """Send the fixed activity reminder on schedule; never wakes Muse."""
    state = state or ReminderState(cfg.base_dir / "state" / "reminder.json")
    while not stop.is_set():
        try:
            slot = state.due(datetime.now(timezone.utc), cfg)
            if slot and cfg.allowed_openid:
                client.send_c2c(cfg.proactive_openid, cfg.reminder_text)
                state.mark(slot)
                log.info("reminder sent slot=%s", slot)
        except Exception as exc:  # keep loop alive; never log secrets
            log.warning("reminder failed: %s", redact(str(exc)))
        stop.wait(20)


def run_gateway(cfg: Config) -> None:
    """Connect QQ WebSocket gateway via aiohttp, honouring proxy env.

    Muse VM has no direct egress: REST (urllib) and WSS (aiohttp proxy=)
    both go through the egress proxy from https_proxy/HTTPS_PROXY.
    Reconnects with backoff; resumes session when possible.
    """
    import asyncio
    import json as _json
    import os

    try:
        import aiohttp
    except ImportError:
        sys.exit("aiohttp not installed; pip install -r requirements.txt")

    queue = Queue(cfg.base_dir / "queue")
    client = QQClient(cfg)
    stop = threading.Event()
    threading.Thread(target=reminder_loop, args=(cfg, client, stop), daemon=True).start()

    proxy = os.environ.get("https_proxy") or os.environ.get("HTTPS_PROXY") or None
    state = {"session_id": None, "seq": None}

    async def gateway_url(session) -> str:
        token = client.access_token()
        async with session.get(
            "https://api.sgroup.qq.com/gateway",
            headers={"Authorization": f"QQBot {token}", "X-Union-Appid": cfg.app_id},
            proxy=proxy, timeout=aiohttp.ClientTimeout(total=60),
        ) as resp:
            data = await resp.json()
            if resp.status != 200 or not data.get("url"):
                raise RuntimeError(f"gateway fetch failed status={resp.status} code={data.get('code')}")
            return data["url"]

    async def one_connection(session) -> None:
        url = await gateway_url(session)
        async with session.ws_connect(url, proxy=proxy, heartbeat=None,
                                      timeout=aiohttp.ClientTimeout(total=60)) as ws:
            log.info("websocket connected")
            heartbeat_task = None
            try:
                async for raw in ws:
                    if raw.type != aiohttp.WSMsgType.TEXT:
                        if raw.type in (aiohttp.WSMsgType.CLOSED, aiohttp.WSMsgType.ERROR):
                            break
                        continue
                    payload = _json.loads(raw.data)
                    op = payload.get("op")
                    if payload.get("s") is not None:
                        state["seq"] = payload["s"]
                    if op == 10:  # Hello
                        interval = (payload.get("d") or {}).get("heartbeat_interval", 45000) / 1000
                        async def heartbeat():
                            while True:
                                await asyncio.sleep(interval)
                                await ws.send_json({"op": 1, "d": state["seq"]})
                        heartbeat_task = asyncio.create_task(heartbeat())
                        token = client.access_token()
                        if state["session_id"]:
                            await ws.send_json({"op": 6, "d": {
                                "token": f"QQBot {token}",
                                "session_id": state["session_id"],
                                "seq": state["seq"]}})
                            log.info("resume sent")
                        else:
                            await ws.send_json({"op": 2, "d": {
                                "token": f"QQBot {token}",
                                "intents": 1 << 25,  # C2C private messages
                                "shard": [0, 1],
                                "properties": {"$os": "linux", "$browser": "muse-qqbot",
                                               "$device": "muse-vm"}}})
                            log.info("identify sent")
                    elif op == 0:  # Dispatch
                        event_type = payload.get("t")
                        d = payload.get("d") or {}
                        if event_type == "READY":
                            state["session_id"] = d.get("session_id")
                            log.info("gateway READY session=%s", str(state["session_id"])[:8])
                        elif event_type == "RESUMED":
                            log.info("gateway RESUMED")
                        elif event_type == "C2C_MESSAGE_CREATE":
                            author = d.get("author") or {}
                            event = {
                                "msg_id": d.get("id", ""),
                                "author_openid": author.get("user_openid", ""),
                                "content": d.get("content", "") or "",
                                "attachments": d.get("attachments") or [],
                                "timestamp": d.get("timestamp"),
                            }
                            try:
                                result = handle_c2c_event(event, cfg, queue, client)
                                log.info("c2c event -> %s", result)
                            except Exception as exc:
                                log.warning("c2c handling failed: %s", redact(str(exc)))
                        else:
                            log.info("dispatch ignored type=%s", event_type)
                    elif op == 7:  # Reconnect
                        log.info("gateway requested reconnect")
                        break
                    elif op == 9:  # Invalid session
                        log.warning("invalid session, will re-identify")
                        state["session_id"] = None
                        state["seq"] = None
                        break
                    elif op == 11:
                        pass  # heartbeat ack
            finally:
                if heartbeat_task:
                    heartbeat_task.cancel()
            log.info("websocket closed code=%s", ws.close_code)
            if ws.close_code == 4009:
                state["session_id"] = None
                state["seq"] = None

    async def main_loop() -> None:
        backoff = 1
        async with aiohttp.ClientSession(trust_env=True) as session:
            while True:
                try:
                    await one_connection(session)
                    backoff = 1
                except Exception as exc:
                    log.warning("gateway error: %s", redact(str(exc)))
                log.info("reconnecting in %ss", backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30)

    try:
        asyncio.run(main_loop())
    except KeyboardInterrupt:
        stop.set()


def load_proxy_env() -> None:
    """Load proxy.env ourselves: systemd EnvironmentFile mangles credential
    URLs (407), so the unit does not use it. Values are never logged."""
    import os
    path = load_config.__globals__["BASE_DIR"] / "proxy.env"
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        os.environ[key.strip()] = value.strip().strip('"').strip("'")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--dry-run", action="store_true",
                        help="validate .env and directories without any network")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    load_proxy_env()
    cfg = load_config()
    Queue(cfg.base_dir / "queue").pending_count()
    if args.dry_run:
        print("dry-run ok: .env present (0600), credentials set, "
              f"allowlist={'set' if cfg.allowed_openid else 'EMPTY (bootstrap /whoami mode)'}, "
              f"tz={cfg.timezone}, reminder_weekdays={cfg.reminder_weekdays}, "
              f"reminder_hours={cfg.reminder_hours}, briefing {cfg.briefing_hour}:00")
        return
    run_gateway(cfg)


if __name__ == "__main__":
    main()
