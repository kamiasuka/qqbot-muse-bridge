"""Send a passive C2C reply for one queued message, then archive it.

Usage:
  python3 send_reply.py queue/processing/<file>.json --text-file reply.txt
  python3 send_reply.py queue/processing/<file>.json "回复文本"

Passive C2C replies are capped at 4 chunks per inbound msg_id; longer text
fails loudly unless --overflow-proactive is given (extra chunks then go out
as proactive messages, which this bot is already proven able to send).
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from qqbot_common import (PASSIVE_MAX_REPLIES, History, QQClient, Queue,
                          chunk_text, load_config, redact)


def send_reply(queue_file: Path, text: str, cfg, client: QQClient,
               *, overflow_proactive: bool = False) -> dict:
    msg = json.loads(queue_file.read_text(encoding="utf-8"))
    chunks = chunk_text(text, max_bytes=cfg.max_bytes, max_chars=cfg.max_chars)
    if not chunks:
        raise ValueError("empty reply text")
    if len(chunks) > PASSIVE_MAX_REPLIES and not overflow_proactive:
        raise ValueError(
            f"reply needs {len(chunks)} chunks > passive cap {PASSIVE_MAX_REPLIES}; "
            "shorten it or pass --overflow-proactive")
    import hashlib
    text_hash = hashlib.sha256(text.encode()).hexdigest()
    start = int(msg.get("sent_chunks", 0)) if msg.get("reply_hash") == text_hash else 0
    results = []
    for i in range(start, len(chunks)):
        passive = i < PASSIVE_MAX_REPLIES
        results.append(client.send_c2c(msg["author_openid"], chunks[i],
                                       msg_id=msg["msg_id"] if passive else None))
        # Persist progress so a retry resumes instead of resending chunks.
        msg["sent_chunks"] = i + 1
        msg["reply_hash"] = text_hash
        queue_file.write_text(json.dumps(msg, ensure_ascii=False, indent=2), encoding="utf-8")
    Queue(cfg.base_dir / "queue").archive(queue_file, ok=True)
    History(cfg.base_dir / "state" / "history.jsonl").append("assistant", text)
    return {"sent": len(chunks), "resumed_from": start, "responses": results}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("queue_file")
    p.add_argument("text", nargs="?")
    p.add_argument("--text-file")
    p.add_argument("--overflow-proactive", action="store_true")
    args = p.parse_args()
    text = Path(args.text_file).read_text(encoding="utf-8") if args.text_file else (args.text or "")
    cfg = load_config()
    try:
        result = send_reply(Path(args.queue_file), text, cfg, QQClient(cfg),
                            overflow_proactive=args.overflow_proactive)
    except Exception as exc:
        print(json.dumps({"sent": 0, "error": redact(str(exc))}, ensure_ascii=False))
        sys.exit(1)
    print(json.dumps({"sent": result["sent"]}, ensure_ascii=False))


if __name__ == "__main__":
    main()
