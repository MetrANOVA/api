#!/bin/sh
set -eu

if [ "${METRANOVA_CONFIG_GEN_DEVCONTAINER:-}" != 1 ]; then
    exit 0
fi

if ! command -v code >/dev/null 2>&1; then
    echo "VS Code's remote CLI is unavailable; the live CDS extension was not installed." >&2
    exit 1
fi
if code --list-extensions --show-versions | grep -Fixq 'metranova-local.metranova-live-cds@0.1.4'; then
    exit 0
fi
if [ ! -f /tmp/metranova-live-cds-0.1.4.vsix ]; then
    echo "The live CDS extension package is missing; inspect the devcontainer setup output." >&2
    exit 1
fi
code --install-extension /tmp/metranova-live-cds-0.1.4.vsix --force
