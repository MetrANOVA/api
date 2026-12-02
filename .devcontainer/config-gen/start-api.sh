#!/bin/sh
set -eu

pidfile=/tmp/metranova-config-gen-api.pid
logfile=/tmp/metranova-config-gen-api.log
if [ ! -x /app/.venv/bin/uvicorn ]; then
    echo "The API environment is missing; inspect the devcontainer setup output." >&2
    exit 1
fi
config_dir=/etc/telegraf/telegraf.d
if [ ! -d "$config_dir" ] || [ -L "$config_dir" ]; then
    echo "The shared Telegraf configuration directory is missing or unsafe." >&2
    exit 1
fi
group=$(getent group 1000 | cut -d: -f1)
if [ -z "$group" ]; then
    sudo -n groupadd -g 1000 metranova-config-gen
    group=metranova-config-gen
fi
sudo -n usermod -aG "$group" "$(id -un)"
sg "$group" -c 'exec start-stop-daemon --start --quiet --background --make-pidfile --pidfile /tmp/metranova-config-gen-api.pid --output /tmp/metranova-config-gen-api.log --chdir /app --exec /app/.venv/bin/uvicorn -- admin_api.app:app --host 0.0.0.0 --port 8000'
python - "$pidfile" "$logfile" <<'PY'
import json
import os
import sys
import time
import urllib.error
import urllib.request

pidfile, logfile = sys.argv[1:]
with open(pidfile) as stream:
    pid = int(stream.read())
for _ in range(60):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        raise SystemExit(f"API exited during startup; inspect {logfile}.")
    try:
        with urllib.request.urlopen("http://127.0.0.1:8000/health", timeout=2) as response:
            if json.load(response).get("healthy") is True:
                print("Local MetrANOVA API is ready.")
                break
    except (OSError, ValueError):
        pass
    time.sleep(1)
else:
    raise SystemExit(f"API did not become healthy; inspect {logfile}.")
PY
