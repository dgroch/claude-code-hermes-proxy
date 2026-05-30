#!/bin/sh
set -e
SRC=/opt/data/services/ccproxy-stream
DST=/run/service/ccproxy-stream
LOGDIR=/opt/data/logs/ccproxy-stream
mkdir -p "$DST" "$DST/log" "$DST/supervise" "$DST/event" "$DST/log/supervise" "$DST/log/event" "$LOGDIR"
cp -p "$SRC/run" "$DST/run"
cp -p "$SRC/type" "$DST/type"
cp -p "$SRC/log/run" "$DST/log/run"
chmod +x "$DST/run" "$DST/log/run"
[ -p "$DST/supervise/control" ] || mkfifo "$DST/supervise/control" 2>/dev/null || true
[ -p "$DST/log/supervise/control" ] || mkfifo "$DST/log/supervise/control" 2>/dev/null || true
chmod 0755 "$DST/supervise" "$DST/log/supervise"
chmod 3730 "$DST/event" "$DST/log/event"
rm -f "$DST/down"
echo "[ccproxy-stream] registered at $DST"
