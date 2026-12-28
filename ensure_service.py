"""Render the systemd unit template for review. Does NOT install or start
anything unless --install is passed explicitly at deploy time."""
from __future__ import annotations

import argparse
import sys
from pathlib import Path

BASE = Path(__file__).resolve().parent


def render(python: str) -> str:
    tmpl = (BASE / "templates" / "qqbot-ws.service.tmpl").read_text(encoding="utf-8")
    return tmpl.replace("{BASE_DIR}", str(BASE)).replace("{PYTHON}", python)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--python", default=str(BASE / ".venv" / "bin" / "python"))
    p.add_argument("--install", action="store_true",
                   help="copy rendered unit to /etc/systemd/system (deploy-time only)")
    args = p.parse_args()
    unit = render(args.python)
    out = BASE / "qqbot-ws.service"
    out.write_text(unit, encoding="utf-8")
    print(f"rendered {out} (review before installing)")
    if args.install:
        if not (BASE / ".env").exists():
            sys.exit("refusing to install: .env missing")
        dest = Path("/etc/systemd/system/qqbot-ws.service")
        dest.write_text(unit, encoding="utf-8")
        print(f"installed {dest}; run: systemctl daemon-reload && systemctl enable --now qqbot-ws")


if __name__ == "__main__":
    main()
