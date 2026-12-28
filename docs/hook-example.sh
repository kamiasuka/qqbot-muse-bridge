#!/bin/sh
# EXAMPLE ONLY — not installed, not enabled. At deploy time this logic is
# adapted into a Muse hook: poll queue/pending, wake Muse only when a new
# private message is waiting. The hook itself holds no credentials; Muse
# reads the queue file, generates the reply and calls send_reply.py.
set -eu
PENDING_DIR="${QQBOT_PENDING_DIR:-$HOME/workspace/qqbot-ws/queue/pending}"
count=$(find "$PENDING_DIR" -maxdepth 1 -name '*.json' | wc -l)
if [ "$count" -gt 0 ]; then
  echo "wake: $count QQ private message(s) pending in $PENDING_DIR"
else
  echo "silent"
fi
