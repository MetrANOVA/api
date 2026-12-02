#!/bin/sh
set -eu

mode=launch
case "${1:-}" in
    --fetch-only) mode=fetch; shift ;;
    --vscode-setup) mode=vscode; shift ;;
esac
if { [ "$mode" = vscode ] && [ "$#" -ne 2 ]; } || \
   { [ "$mode" != vscode ] && [ "$#" -ne 1 ]; }; then
    echo "Usage: live-cds.sh [--fetch-only] op://vault/item | --vscode-setup op://vault/item /path/to/config-gen" >&2
    exit 2
fi
link_account=
service_account=0
if [ -n "${OP_SERVICE_ACCOUNT_TOKEN:-}" ]; then
    if [ -n "${OP_CONNECT_HOST:-}" ] || [ -n "${OP_CONNECT_TOKEN:-}" ]; then
        echo "Clear OP_CONNECT_HOST and OP_CONNECT_TOKEN before using a 1Password service account." >&2
        exit 1
    fi
    service_account=1
    unset OP_ACCOUNT OP_SESSION
fi
case "$1" in
    op://*/*) item=${1%/} ;;
    https://start.1password.com/open/i\?*)
        if ! command -v python3 >/dev/null 2>&1; then
            echo "Required command not found: python3" >&2
            exit 1
        fi
        reference=$(python3 - "$1" <<'PY'
import re
import sys
from urllib.parse import parse_qs, urlsplit

try:
    url = urlsplit(sys.argv[1])
    query = parse_qs(url.query, strict_parsing=True)
    if (url.scheme != "https" or url.netloc != "start.1password.com"
            or url.path != "/open/i" or url.fragment):
        raise ValueError
    parts = [query[key] for key in ("a", "v", "i")]
    if any(len(part) != 1 or not re.fullmatch(r"[A-Za-z0-9_-]+", part[0]) for part in parts):
        raise ValueError
except (KeyError, ValueError):
    raise SystemExit("Invalid 1Password item link.")
print("/".join(part[0] for part in parts))
PY
        )
        if [ "$service_account" -eq 0 ]; then
            OP_ACCOUNT=${reference%%/*}
            link_account=$OP_ACCOUNT
            export OP_ACCOUNT
        fi
        item=op://${reference#*/}
        ;;
    *) echo "Expected a 1Password item link or op://vault/item reference." >&2; exit 2 ;;
esac
workspace=$(CDPATH= cd -- "$(dirname -- "$0")/../.." && pwd)
if [ "$mode" = vscode ]; then
    case "$2" in
        /*) [ -d "$2" ] || { echo "Config-gen checkout must be an existing directory." >&2; exit 1; } ;;
        *) echo "Config-gen checkout must be an absolute path." >&2; exit 1 ;;
    esac
    config_gen_dir=$(CDPATH= cd -- "$2" && pwd -P)
    if [ -e "$workspace/.devcontainer/.env" ] || [ -L "$workspace/.devcontainer/.env" ]; then
        echo "Existing .devcontainer/.env will not be overwritten; review it before setup." >&2
        exit 1
    fi
    if [ -n "${CDS_CONFIG_FILE:-}" ] || [ -n "${CDS_CREDENTIALS_FILE:-}" ] || \
       { [ -n "${CONFIG_GEN_DIR:-}" ] && [ "$CONFIG_GEN_DIR" != "$config_gen_dir" ]; }; then
        echo "Existing environment variables would override the VS Code setup; clear them and retry." >&2
        exit 1
    fi
    if ! command -v python3 >/dev/null 2>&1; then
        echo "Required command not found: python3" >&2
        exit 1
    fi
fi
if ! command -v op >/dev/null 2>&1; then
    if [ -x "${HOME:?HOME must be set}/.local/bin/op" ]; then
        PATH="$HOME/.local/bin:$PATH"
        export PATH
    else
        if [ -e "$HOME/.local/bin/op" ] || [ -L "$HOME/.local/bin/op" ]; then
            echo "Existing ~/.local/bin/op is not executable; refusing to overwrite it." >&2
            exit 1
        fi
        printf 'Install the signed 1Password CLI to ~/.local/bin? [y/N] ' >&2
        if ! IFS= read -r answer; then
            echo "No response; 1Password CLI was not installed." >&2
            exit 1
        fi
        case "$answer" in
            y|Y|yes|YES) ;;
            *) echo "1Password CLI is required; installation declined." >&2; exit 1 ;;
        esac
        for command in curl gpg gpgconf unzip python3 awk install; do
            if ! command -v "$command" >/dev/null 2>&1; then
                echo "Required command not found: $command" >&2
                exit 1
            fi
        done
        if [ "$(uname -s)" != Linux ]; then
            echo "Automatic installation supports Linux only; install 1Password CLI manually." >&2
            exit 1
        fi
        case "$(uname -m)" in
            x86_64) arch=amd64 ;;
            aarch64|arm64) arch=arm64 ;;
            *) echo "Unsupported architecture; install 1Password CLI manually." >&2; exit 1 ;;
        esac
        install_dir=$(mktemp -d)
        install_tmp=
        cleanup_install() {
            if [ -n "$install_tmp" ]; then rm -f -- "$install_tmp"; fi
            if [ -d "$install_dir/gnupg" ]; then
                gpgconf --homedir "$install_dir/gnupg" --kill gpg-agent
            fi
            rm -f -- "$install_dir/op.zip" "$install_dir/op" "$install_dir/op.sig" \
                "$install_dir/1password.asc" "$install_dir/gnupg/pubring.kbx" \
                "$install_dir/gnupg/pubring.kbx~" "$install_dir/gnupg/trustdb.gpg" \
                "$install_dir/gnupg/S.gpg-agent" "$install_dir/gnupg/S.gpg-agent.browser" \
                "$install_dir/gnupg/S.gpg-agent.extra" "$install_dir/gnupg/S.gpg-agent.ssh"
            if [ -d "$install_dir/gnupg/private-keys-v1.d" ]; then
                rmdir "$install_dir/gnupg/private-keys-v1.d"
            fi
            if [ -d "$install_dir/gnupg" ]; then rmdir "$install_dir/gnupg"; fi
            rmdir "$install_dir"
        }
        trap cleanup_install EXIT
        trap 'exit 1' HUP INT TERM
        version=$(curl --fail --silent --show-error https://app-updates.agilebits.com/check/1/0/CLI2/en/2.0.0/N | python3 -c 'import json,re,sys; v=json.load(sys.stdin)["version"]; assert isinstance(v,str) and re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+",v); print(v)')
        curl --fail --silent --show-error --location \
            "https://cache.agilebits.com/dist/1P/op2/pkg/v$version/op_linux_${arch}_v$version.zip" \
            --output "$install_dir/op.zip"
        curl --fail --silent --show-error \
            https://downloads.1password.com/linux/keys/1password.asc \
            --output "$install_dir/1password.asc"
        mkdir -m 700 "$install_dir/gnupg"
        fingerprint=$(gpg --homedir "$install_dir/gnupg" --batch --show-keys --with-colons "$install_dir/1password.asc" | awk -F: '$1 == "fpr" {print $10; exit}')
        if [ "$fingerprint" != 3FEF9748469ADBE15DA7CA80AC2D62742012EA22 ]; then
            echo "1Password signing key fingerprint does not match." >&2
            exit 1
        fi
        gpg --homedir "$install_dir/gnupg" --batch --import "$install_dir/1password.asc"
        unzip -q "$install_dir/op.zip" op op.sig -d "$install_dir"
        gpg --homedir "$install_dir/gnupg" --batch --verify "$install_dir/op.sig" "$install_dir/op"
        mkdir -p "$HOME/.local/bin"
        install_tmp=$(mktemp "$HOME/.local/bin/.op.XXXXXXXX")
        install -m 755 "$install_dir/op" "$install_tmp"
        if ! ln "$install_tmp" "$HOME/.local/bin/op"; then
            echo "Could not install op without overwriting an existing file." >&2
            exit 1
        fi
        rm -f -- "$install_tmp"
        install_tmp=
        PATH="$HOME/.local/bin:$PATH"
        export PATH
        if ! op --version >/dev/null; then
            echo "Installed 1Password CLI could not run; inspect ~/.local/bin/op." >&2
            exit 1
        fi
        cleanup_install
        trap - EXIT HUP INT TERM
    fi
fi
if [ -n "$link_account" ]; then
    accounts=$(unset OP_ACCOUNT; op account list --format=json)
    account_mode=$(printf '%s' "$accounts" | python3 -c '
import json
import sys

try:
    accounts = json.load(sys.stdin)
    if not isinstance(accounts, list) or not all(isinstance(a, dict) for a in accounts):
        raise ValueError
    matches = [a for a in accounts if str(a.get("account_uuid", "")).lower() == sys.argv[1].lower()]
    if not matches:
        raise ValueError
except (ValueError, TypeError):
    raise SystemExit("The item account is not configured in 1Password CLI.")
print("single" if len(accounts) == 1 else "multiple")
' "$link_account")
    unset accounts
    if [ "$account_mode" = single ]; then
        unset OP_ACCOUNT
    fi
fi
if [ "$mode" != fetch ]; then
    for command in docker; do
        if ! command -v "$command" >/dev/null 2>&1; then
            echo "Required command not found: $command" >&2
            exit 1
        fi
    done
    if [ "$mode" = launch ]; then
        if ! command -v devcontainer >/dev/null 2>&1; then
            echo "Required command not found: devcontainer" >&2
            exit 1
        fi
        case "${CONFIG_GEN_DIR:-}" in
            /*) [ -d "$CONFIG_GEN_DIR" ] || { echo "CONFIG_GEN_DIR must be an existing directory" >&2; exit 1; } ;;
            *) echo "Set CONFIG_GEN_DIR to an absolute config-gen checkout path" >&2; exit 1 ;;
        esac
    fi
    for label in devcontainer.local_folder vsch.local.folder; do
        existing=$(docker ps -aq --filter "label=$label=$workspace")
        if [ -n "$existing" ]; then
            echo "An existing workspace devcontainer may have stale mounts; stop and remove it before launching." >&2
            exit 1
        fi
    done
fi

umask 077
private_dir=$(mktemp -d)
private_dir=$(CDPATH= cd -- "$private_dir" && pwd -P)
complete=0
cleanup() {
    if [ "$complete" -eq 0 ]; then
        rm -f -- "$private_dir/cds-credentials.xml" "$private_dir/generator.toml"
        rmdir -- "$private_dir"
    fi
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM

if [ "$service_account" -eq 1 ]; then
    echo "Using 1Password service account."
else
    echo "Checking 1Password sign-in."
    if ! op whoami >/dev/null 2>&1; then
        echo "Signing in to 1Password."
        if ! session=$(op signin --raw); then
            echo "1Password sign-in failed." >&2
            exit 1
        fi
        if [ -n "$session" ]; then
            echo "1Password sign-in returned nonempty output."
        else
            echo "1Password sign-in returned no session token; desktop app integration may still authenticate."
        fi
        export OP_SESSION="$session"
        unset session
    fi
    if op whoami >/dev/null 2>&1; then
        echo "1Password identity check succeeded."
    else
        echo "1Password identity check failed; attempting attachment reads."
    fi
fi
echo "Reading 1Password attachments."
op read --file-mode 0600 --out-file "$private_dir/cds-credentials.xml" "$item/cds-credentials.xml"
op read --file-mode 0600 --out-file "$private_dir/generator.toml" "$item/generator.toml"
unset OP_SESSION OP_SERVICE_ACCOUNT_TOKEN

if [ "$mode" = launch ]; then
    export CDS_CREDENTIALS_FILE="$private_dir/cds-credentials.xml"
    export CDS_CONFIG_FILE="$private_dir/generator.toml"
    export TELEGRAF_CONFIG_GID="${TELEGRAF_CONFIG_GID:-$(id -g)}"
    if ! devcontainer up --workspace-folder "$workspace" --config "$workspace/.devcontainer/config-gen/devcontainer.json"; then
        echo "Devcontainer launch failed; a partially created container may need inspection." >&2
        exit 1
    fi
elif [ "$mode" = vscode ]; then
    python3 - "$workspace/.devcontainer/.env" "$config_gen_dir" \
        "$private_dir/cds-credentials.xml" "$private_dir/generator.toml" \
        "${TELEGRAF_CONFIG_GID:-$(id -g)}" <<'PY'
import os
import sys
import tempfile

target, config_dir, credentials, config, gid = sys.argv[1:]
values = {
    "CONFIG_GEN_DIR": config_dir,
    "CDS_CREDENTIALS_FILE": credentials,
    "CDS_CONFIG_FILE": config,
    "TELEGRAF_CONFIG_GID": gid,
}
if any("\n" in value or "\r" in value for value in values.values()):
    raise SystemExit("Paths containing newlines cannot be used in the Compose environment file.")
fd, temporary = tempfile.mkstemp(prefix=".config-gen-env-", dir=os.path.dirname(target))
try:
    with os.fdopen(fd, "w") as stream:
        for key, value in values.items():
            escaped = value.replace("\\", "\\\\").replace('"', '\\"').replace("$", "$$")
            stream.write(f'{key}="{escaped}"\n')
    os.link(temporary, target)
finally:
    os.unlink(temporary)
PY
    echo "VS Code setup complete. Select the config-gen devcontainer and reopen the folder."
    echo "To reset setup, remove the task-created .devcontainer/.env after removing the container."
fi
complete=1
printf 'Private CDS files: %s\n' "$private_dir"
echo "Remove these files and their directory when they are no longer in use."
