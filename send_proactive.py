"""Send a proactive C2C message (daily briefing, reminders, notices).

Usage:
  python3 send_proactive.py --text-file briefing.txt --numbered
  python3 send_proactive.py "早安，宝宝"
  python3 send_proactive.py --wakeup "今日主线：…"   # interaction-recall fallback

Defaults to the allowlisted owner openid. Long text is chunked; --numbered
prefixes each chunk with （i/N）. Exits non-zero on the first failed chunk so
the caller (Muse cron) can report instead of silently dropping segments.
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from qqbot_common import QQClient, chunk_text, load_config, redact


def send_proactive(text: str, cfg, client: QQClient, *, openid: str = "",
                   numbered: bool = False, wakeup: bool = False) -> dict:
    target = openid or cfg.proactive_openid or cfg.allowed_openid
    if not target:
        raise ValueError("no target openid: set QQ_ALLOWED_OPENID or pass --openid")
    chunks = chunk_text(text, max_bytes=cfg.max_bytes, max_chars=cfg.max_chars,
                        numbered=numbered)
    if not chunks:
        raise ValueError("empty text")
    if wakeup and len(chunks) > 1:
        raise ValueError("wakeup recall allows a single message; shorten the text")
    import hashlib
    state_dir = cfg.base_dir / "state"
    state_dir.mkdir(parents=True, exist_ok=True)
    key = hashlib.sha256((target + "\n" + text).encode()).hexdigest()[:16]
    state_path = state_dir / f"proactive-{key}.json"
    start = 0
    try:
        start = int(json.loads(state_path.read_text()).get("sent", 0))
    except Exception:
        start = 0
    if start >= len(chunks):
        start = 0
    try:
        for i in range(start, len(chunks)):
            client.send_c2c(target, chunks[i], is_wakeup=wakeup)
            state_path.write_text(json.dumps({"sent": i + 1, "total": len(chunks)}))
    except Exception as exc:
        sent_now = 0
        try:
            sent_now = int(json.loads(state_path.read_text()).get("sent", start))
        except Exception:
            sent_now = start
        raise RuntimeError(f"proactive send failed at chunk {sent_now + 1}/{len(chunks)} "
                           f"(already sent {sent_now}, retry resumes): {exc}") from exc
    state_path.unlink(missing_ok=True)
    return {"sent": len(chunks), "resumed_from": start}


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("text", nargs="?")
    p.add_argument("--text-file")
    p.add_argument("--openid", default="")
    p.add_argument("--numbered", action="store_true")
    p.add_argument("--wakeup", action="store_true")
    args = p.parse_args()
    text = Path(args.text_file).read_text(encoding="utf-8") if args.text_file else (args.text or "")
    cfg = load_config()
    try:
        result = send_proactive(text, cfg, QQClient(cfg), openid=args.openid,
                                numbered=args.numbered, wakeup=args.wakeup)
    except Exception as exc:
        print(json.dumps({"sent": 0, "error": redact(str(exc))}, ensure_ascii=False))
        sys.exit(1)
    print(json.dumps(result, ensure_ascii=False))


if __name__ == "__main__":
    main()
