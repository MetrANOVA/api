#!/bin/sh
set -eu

if [ -f /opt/metranova-config-gen/pyproject.toml ] && [ -f /opt/metranova-config-gen/uv.lock ]; then
    echo "Using the mounted config-gen checkout."
    exit 0
fi

script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
revision=$(cat "$script_dir/generator-revision")
case "$revision" in
    *[!0-9a-f]* | "") echo "Invalid config-gen revision." >&2; exit 1 ;;
esac
if [ "${#revision}" -ne 40 ]; then
    echo "Config-gen revision must be a full Git commit ID." >&2
    exit 1
fi
cache="${HOME:?HOME must be set}/.cache/metranova-config-gen"
target="$cache/$revision"
if [ -e "$target" ]; then
    if [ "$(git -C "$target" rev-parse HEAD)" != "$revision" ] || \
       [ -n "$(git -C "$target" status --porcelain --untracked-files=normal)" ]; then
        echo "Existing config-gen cache is not clean at the expected revision: $target" >&2
        exit 1
    fi
    exit 0
fi
mkdir -p "$cache"
temporary=$(mktemp -d "$cache/.clone.XXXXXXXX")
cleanup() {
    rm -rf -- "$temporary"
}
trap cleanup EXIT
trap 'exit 1' HUP INT TERM
git clone --no-checkout \
    https://github.grnoc.iu.edu/NDCA/metranova-config-gen.git "$temporary/checkout"
git -C "$temporary/checkout" checkout --detach "$revision"
if [ "$(git -C "$temporary/checkout" rev-parse HEAD)" != "$revision" ]; then
    echo "Config-gen checkout did not match the expected revision." >&2
    exit 1
fi
if [ -e "$target" ]; then
    echo "Config-gen cache appeared during setup; retry rather than overwrite it." >&2
    exit 1
fi
mv "$temporary/checkout" "$target"
echo "Config-gen ready at $target."
