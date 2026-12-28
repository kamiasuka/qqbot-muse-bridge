"""Shared core for the QQ official-bot (C2C private chat only) bridge.

Stdlib-only on purpose: queueing, chunking, dedupe, reminder scheduling and
the REST send path must stay reviewable and testable offline. The WebSocket
gateway itself is delegated to qq-botpy in bot.py (lazy import).

Secrets policy:
- Credentials are read only from a .env file with mode 0600.
- Nothing in this module logs secret values or proxy URLs.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import os
import re
import secrets
import stat
import time
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

BASE_DIR = Path(__file__).resolve().parent
TOKEN_URL = "https://bots.qq.com/app/getAppAccessToken"
API_BASE = "https://api.sgroup.qq.com"

# Conservative single-message limits. Community measurements disagree
# (2000 bytes vs ~1800 chars); staying under both avoids silent truncation.
DEFAULT_MAX_BYTES = 1900
DEFAULT_MAX_CHARS = 900
PASSIVE_MAX_REPLIES = 4  # C2C: per inbound msg_id


class ConfigError(RuntimeError):
    pass


@dataclass
class Config:
    app_id: str = ""
    app_secret: str = ""
    allowed_openid: str = ""
    proactive_openid: str = ""
    timezone: str = "Asia/Shanghai"
    # ISO weekdays Mon=1..Sun=7; hours are local start-of-hour slots.
    reminder_weekdays: tuple = (1, 2, 3, 4, 5)
    reminder_hours: tuple = (9, 10, 11, 14, 15, 16, 17, 18, 19, 20, 21)
    reminder_interval_minutes: int = 60
    reminder_text: str = "起来活动一下吧～离开椅子走动 2-3 分钟，伸伸腰、喝口水。别久坐啦。"
    briefing_hour: int = 8
    max_bytes: int = DEFAULT_MAX_BYTES
    max_chars: int = DEFAULT_MAX_CHARS
    base_dir: Path = BASE_DIR

    @property
    def tz(self) -> ZoneInfo:
        return ZoneInfo(self.timezone)


def _parse_env_text(text: str) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in text.splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        out[key.strip()] = value.strip().strip('"').strip("'")
    return out


def _parse_int_ranges(text: str, lo: int, hi: int) -> tuple:
    out = []
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            a, b = part.split("-", 1)
            out.extend(range(int(a), int(b) + 1))
        else:
            out.append(int(part))
    vals = tuple(sorted(set(out)))
    if not vals or vals[0] < lo or vals[-1] > hi:
        raise ConfigError(f"values must be within {lo}-{hi}: {text!r}")
    return vals


def load_config(env_path: Path | None = None, *, require_secrets: bool = True) -> Config:
    """Load config from a 0600 .env. Refuses group/world-readable files."""
    path = env_path or (BASE_DIR / ".env")
    if not path.exists():
        if require_secrets:
            raise ConfigError(f"missing {path}; copy .env.example and fill it locally")
        return Config()
    mode = stat.S_IMODE(path.stat().st_mode)
    if mode & 0o077:
        raise ConfigError(f"{path} must be mode 0600 (got {oct(mode)}); run: chmod 600 .env")
    raw = _parse_env_text(path.read_text(encoding="utf-8"))
    cfg = Config(
        app_id=raw.get("QQ_BOT_APP_ID", ""),
        app_secret=raw.get("QQ_BOT_APP_SECRET", ""),
        allowed_openid=raw.get("QQ_ALLOWED_OPENID", ""),
        proactive_openid=raw.get("QQ_PROACTIVE_OPENID", "") or raw.get("QQ_ALLOWED_OPENID", ""),
        timezone=raw.get("QQ_TIMEZONE", "Asia/Shanghai"),
        reminder_weekdays=_parse_int_ranges(raw.get("QQ_REMINDER_WEEKDAYS", "1-5"), 1, 7),
        reminder_hours=_parse_int_ranges(raw.get("QQ_REMINDER_HOURS", "9-11,14-21"), 0, 23),
        reminder_interval_minutes=int(raw.get("QQ_REMINDER_INTERVAL_MINUTES", "60")),
        reminder_text=raw.get("QQ_REMINDER_TEXT", Config.reminder_text),
        briefing_hour=int(raw.get("QQ_BRIEFING_HOUR", "8")),
        max_bytes=int(raw.get("QQ_MAX_MESSAGE_BYTES", str(DEFAULT_MAX_BYTES))),
        max_chars=int(raw.get("QQ_MAX_MESSAGE_CHARS", str(DEFAULT_MAX_CHARS))),
    )
    if require_secrets and (not cfg.app_id or not cfg.app_secret):
        raise ConfigError("QQ_BOT_APP_ID / QQ_BOT_APP_SECRET not set in .env")
    return cfg


_SECRET_PATTERNS = [
    re.compile(r"(?i)(app_?secret|client_?secret|access_?token|sendkey|password)\s*[=:]\s*\S+"),
    re.compile(r"://[^/@\s]+@"),  # proxy credentials in URLs
]


def redact(text: str) -> str:
    for pat in _SECRET_PATTERNS:
        text = pat.sub(lambda m: m.group(0).split("=")[0].split(":")[0] + "=***"
                        if "=" in m.group(0) or ":" in m.group(0) and "://" not in m.group(0)
                        else "://***@", text)
    return text


# ---------------------------------------------------------------- chunking

def _fits(text: str, max_bytes: int, max_chars: int) -> bool:
    return len(text) <= max_chars and len(text.encode("utf-8")) <= max_bytes


def _hard_split(text: str, max_bytes: int, max_chars: int) -> list[str]:
    parts, buf = [], ""
    for ch in text:
        if buf and not _fits(buf + ch, max_bytes, max_chars):
            parts.append(buf)
            buf = ch
        else:
            buf += ch
    if buf:
        parts.append(buf)
    return parts


def chunk_text(text: str, *, max_bytes: int = DEFAULT_MAX_BYTES,
               max_chars: int = DEFAULT_MAX_CHARS, numbered: bool = False) -> list[str]:
    """Split long text on paragraph/sentence boundaries under byte+char caps."""
    text = text.strip()
    if not text:
        return []
    # Reserve room for the "（1/N）\n" prefix when numbering.
    reserve = 12 if numbered else 0
    mb, mc = max_bytes - reserve, max_chars - reserve
    units: list[str] = []
    for para in re.split(r"\n{2,}", text):
        para = para.strip()
        if not para:
            continue
        if _fits(para, mb, mc):
            units.append(para)
        else:
            for sent in re.split(r"(?<=[。！？!?；;])\s*", para):
                if not sent:
                    continue
                units.extend([sent] if _fits(sent, mb, mc) else _hard_split(sent, mb, mc))
    chunks: list[str] = []
    buf = ""
    for unit in units:
        cand = f"{buf}\n\n{unit}" if buf else unit
        if buf and not _fits(cand, mb, mc):
            chunks.append(buf)
            buf = unit
        else:
            buf = cand
    if buf:
        chunks.append(buf)
    if numbered and len(chunks) > 1:
        chunks = [f"（{i}/{len(chunks)}）\n{c}" for i, c in enumerate(chunks, 1)]
    return chunks


# ------------------------------------------------------------------- queue

@dataclass
class Queue:
    base: Path = field(default_factory=lambda: BASE_DIR / "queue")

    def _dir(self, name: str) -> Path:
        d = self.base / name
        d.mkdir(parents=True, exist_ok=True)
        return d

    def enqueue(self, msg: dict) -> Path | None:
        """Atomically enqueue; returns None when the msg_id was already seen."""
        msg_id = str(msg.get("msg_id") or "")
        if not msg_id:
            raise ValueError("msg_id is required")
        seen = self._dir("seen") / (hashlib.sha256(msg_id.encode()).hexdigest() + ".seen")
        try:
            fd = os.open(seen, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            return None
        os.close(fd)
        name = f"{int(time.time() * 1000)}-{hashlib.sha256(msg_id.encode()).hexdigest()[:12]}.json"
        tmp = self._dir("pending") / (name + ".tmp")
        tmp.write_text(json.dumps(msg, ensure_ascii=False, indent=2), encoding="utf-8")
        tmp.chmod(0o600)
        final = self._dir("pending") / name
        tmp.rename(final)
        return final

    def claim_next(self) -> Path | None:
        for item in sorted(self._dir("pending").glob("*.json")):
            dest = self._dir("processing") / item.name
            try:
                item.rename(dest)  # atomic: first claimer wins
                return dest
            except FileNotFoundError:
                continue
        return None

    def archive(self, path: Path, ok: bool) -> Path:
        dest = self._dir("done" if ok else "failed") / path.name
        path.rename(dest)
        return dest

    def pending_count(self) -> int:
        return len(list(self._dir("pending").glob("*.json")))


# ----------------------------------------------------------------- msg_seq

class MsgSeq:
    """Persisted monotonic msg_seq so passive replies never reuse a value."""

    def __init__(self, state_path: Path | None = None):
        self.path = state_path or (BASE_DIR / "state" / "msg_seq.json")
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def next(self) -> int:
        lock_path = self.path.with_suffix(".lock")
        with open(lock_path, "a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            try:
                value = json.loads(self.path.read_text())["value"]
            except Exception:
                value = secrets.randbelow(1_000_000_000)
            value = (value + 1) % 2_147_483_647 or 1
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text(json.dumps({"value": value}))
            tmp.rename(self.path)
            return value


# ---------------------------------------------------------------- QQ REST

class QQClient:
    """Minimal C2C REST client. `transport(method,url,headers,body)->dict`
    is injectable so tests never touch the network."""

    def __init__(self, cfg: Config, transport=None):
        self.cfg = cfg
        self.transport = transport or self._urllib_transport
        self._token: str = ""
        self._token_expires: float = 0.0
        self.seq = MsgSeq(cfg.base_dir / "state" / "msg_seq.json")

    @staticmethod
    def _urllib_transport(method: str, url: str, headers: dict, body: dict) -> dict:
        # urllib honours http_proxy/https_proxy env vars (CONNECT for https),
        # which is how this VM reaches the internet. Never log headers/body.
        req = urllib.request.Request(
            url, method=method,
            data=json.dumps(body).encode("utf-8"),
            headers={"Content-Type": "application/json", **headers},
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            return json.loads(resp.read().decode("utf-8") or "{}")

    def access_token(self) -> str:
        if self._token and time.time() < self._token_expires - 60:
            return self._token
        data = self.transport("POST", TOKEN_URL, {},
                              {"appId": self.cfg.app_id, "clientSecret": self.cfg.app_secret})
        if not data.get("access_token"):
            raise RuntimeError(f"token fetch failed code={data.get('code')} message={data.get('message')}")
        self._token = data["access_token"]
        self._token_expires = time.time() + int(data.get("expires_in", 7200))
        return self._token

    def build_payload(self, content: str, *, msg_id: str | None = None,
                      is_wakeup: bool = False) -> dict:
        payload: dict = {"content": content, "msg_type": 0, "msg_seq": self.seq.next()}
        if msg_id:
            payload["msg_id"] = msg_id
        if is_wakeup:
            payload.pop("msg_id", None)  # mutually exclusive with passive reply
            payload["is_wakeup"] = True
        return payload

    def send_c2c(self, openid: str, content: str, *, msg_id: str | None = None,
                 is_wakeup: bool = False) -> dict:
        url = f"{API_BASE}/v2/users/{openid}/messages"
        headers = {"Authorization": f"QQBot {self.access_token()}"}
        data = self.transport("POST", url, headers,
                              self.build_payload(content, msg_id=msg_id, is_wakeup=is_wakeup))
        code = data.get("code")
        if code not in (None, 0):
            raise RuntimeError(f"QQ send failed code={code} message={data.get('message')}")
        return data

    def send_chunks(self, openid: str, chunks: list[str], *,
                    msg_id: str | None = None) -> list[dict]:
        return [self.send_c2c(openid, c, msg_id=msg_id) for c in chunks]


# ------------------------------------------------------------- reminders

def reminder_slot(now: datetime, cfg: Config) -> str | None:
    """Slot id if a fixed hourly reminder is due at `now`, else None."""
    local = now.astimezone(cfg.tz)
    if local.isoweekday() not in cfg.reminder_weekdays:
        return None
    if local.hour not in cfg.reminder_hours:
        return None
    step = cfg.reminder_interval_minutes
    if step <= 0 or local.minute % step != 0:
        return None
    return local.strftime("%Y-%m-%dT%H:%M")


def next_reminder_time(now: datetime, cfg: Config) -> datetime:
    local = now.astimezone(cfg.tz).replace(second=0, microsecond=0)
    cand = local + timedelta(minutes=1)
    for _ in range(60 * 24 * 8):
        if reminder_slot(cand, cfg):
            return cand
        cand += timedelta(minutes=1)
    raise RuntimeError("no reminder slot in next 8 days; check config")


class ReminderState:
    """Remembers the last sent slot so restarts don't double-send."""

    def __init__(self, path: Path | None = None):
        self.path = path or (BASE_DIR / "state" / "reminder.json")
        self.path.parent.mkdir(parents=True, exist_ok=True)

    def last_slot(self) -> str:
        try:
            return json.loads(self.path.read_text()).get("last_slot", "")
        except Exception:
            return ""

    def mark(self, slot: str) -> None:
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps({"last_slot": slot}))
        tmp.rename(self.path)

    def due(self, now: datetime, cfg: Config) -> str | None:
        # Catch up a slot missed during brief downtime (<=15 min late),
        # but never resend the last sent slot.
        for back in range(16):
            slot = reminder_slot(now - timedelta(minutes=back), cfg)
            if slot and slot != self.last_slot():
                return slot
        return None


class History:
    """Recent QQ conversation turns (capped), for context across wake-ups."""
    def __init__(self, path: Path | None = None, cap: int = 50):
        self.path = path or (BASE_DIR / "state" / "history.jsonl")
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.cap = cap
    def append(self, role: str, text: str) -> None:
        if not text:
            return
        lock_path = self.path.with_suffix(".lock")
        with open(lock_path, "a+") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            rows = self.read(self.cap)
            rows.append({"role": role, "text": text[:2000], "ts": time.time()})
            tmp = self.path.with_suffix(".tmp")
            tmp.write_text("\n".join(json.dumps(r, ensure_ascii=False) for r in rows[-self.cap:]) + "\n", encoding="utf-8")
            tmp.chmod(0o600)
            tmp.rename(self.path)
    def read(self, n: int = 20) -> list:
        try:
            rows = [json.loads(l) for l in self.path.read_text(encoding="utf-8").splitlines() if l.strip()]
        except Exception:
            return []
        return rows[-n:]
