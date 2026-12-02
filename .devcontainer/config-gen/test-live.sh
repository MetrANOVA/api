#!/bin/sh
set -eu

if [ "$#" -ne 1 ] || [ ! -f "$1/generator.toml" ] || [ ! -f "$1/cds-credentials.xml" ]; then
    echo "Live CDS attachments are missing; configure live CDS again." >&2
    exit 1
fi

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
umask 077
work=$(mktemp -d "${TMPDIR:-/tmp}/metranova-live-test.XXXXXXXX")
config=$work/generated.conf
metrics=$work/metrics
log=$work/diagnostics.log
keep_log=0
cleanup() {
    rm -f -- "$config" "$metrics"
    if [ "$keep_log" -eq 0 ]; then
        rm -f -- "$log"
        rmdir -- "$work"
    fi
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

echo "Generating a private Telegraf configuration (the configured inventory cache may be used)."
if ! sh "$script_dir/run.sh" generate --config "$1/generator.toml" \
    --credentials "$1/cds-credentials.xml" --output "$config" > /dev/null 2>"$log"; then
    keep_log=1
    echo "Configuration generation failed. Private diagnostics: $log" >&2
    exit 1
fi

echo "Running one Telegraf test gather against the configured devices; outputs are disabled."
if timeout 180 telegraf --config "$config" --test >"$metrics" 2>"$log"; then
    status=0
else
    status=$?
fi
error_count=$(awk '/(^|[[:space:]])E!([[:space:]]|$)/ { count++ } END { print count+0 }' "$log")
metric_count=$(awk '/^> / { count++ } END { print count+0 }' "$metrics")
if ! python3 "$script_dir/summarize-live.py" "$config" "$metrics" "$log"; then
    keep_log=1
    echo "Could not summarize the live test. Private diagnostics: $log" >&2
    exit 1
fi
echo "Telegraf exit status: $status."
if [ "$status" -ne 0 ] || [ "$error_count" -ne 0 ] || [ "$metric_count" -eq 0 ]; then
    keep_log=1
    echo "Live Telegraf test failed or was incomplete. Private diagnostics: $log" >&2
    echo "Diagnostics may contain device information; handle them as sensitive." >&2
    exit 1
fi
echo "Telegraf emitted metrics with no error-level logs. This does not verify ingestion or deployment."
