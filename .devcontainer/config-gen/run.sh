#!/bin/sh
set -eu

export UV_PROJECT_ENVIRONMENT="${HOME}/.cache/metranova-config-gen-venv"
if command -v uv >/dev/null 2>&1; then
    uv_command=uv
elif [ -x "${HOME}/.local/bin/uv" ]; then
    uv_command="${HOME}/.local/bin/uv"
else
    echo "uv is unavailable; inspect the devcontainer setup output." >&2
    exit 1
fi
if [ -f /opt/metranova-config-gen/pyproject.toml ] && [ -f /opt/metranova-config-gen/uv.lock ]; then
    project=/opt/metranova-config-gen
else
    script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
    revision=$(cat "$script_dir/generator-revision")
    project="${HOME}/.cache/metranova-config-gen/$revision"
    if [ ! -f "$project/pyproject.toml" ] || [ ! -f "$project/uv.lock" ]; then
        echo "Config-gen is not set up. Rebuild the devcontainer or check post-create output." >&2
        exit 1
    fi
fi
exec "$uv_command" run --frozen --project "$project" metranova-config-gen "$@"
