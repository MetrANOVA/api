import importlib.util
import json
import os
import shutil
import subprocess
import threading
from http.server import ThreadingHTTPServer
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

import pytest


path = Path(__file__).resolve().parents[2] / ".devcontainer/config-gen/cds_simulator.py"
spec = importlib.util.spec_from_file_location("cds_simulator", path)
simulator = importlib.util.module_from_spec(spec)
spec.loader.exec_module(simulator)


def test_fixture_cds_serves_inventory_and_rejects_unknown_methods(monkeypatch):
    monkeypatch.setattr(simulator.socket, "gethostbyname", lambda name: "192.0.2.1")
    server = ThreadingHTTPServer(("127.0.0.1", 0), simulator.Handler)
    thread = threading.Thread(target=server.serve_forever)
    thread.start()
    try:
        base = f"http://127.0.0.1:{server.server_port}"

        def request(path, method, **parameters):
            data = urlencode({"method": method, **parameters}).encode()
            return urlopen(Request(base + path, data=data), timeout=5)

        with request("/network.cgi", "get_networks", name="Config Gen Fixture") as response:
            assert json.load(response)["results"] == [{"network_id": 1}]
        with request(
            "/node.cgi", "get_nodes", network_id=1, cds_consumer_id=2,
            node_role_code="rtr",
        ) as response:
            node = json.load(response)["results"][0]
            assert node["name"] == "snmp-simulator"
            assert node["management_address"] == "192.0.2.1"
        with pytest.raises(HTTPError) as error:
            request("/network.cgi", "get_networks", name="Other")
        assert error.value.code == 400
        with pytest.raises(HTTPError) as error:
            request("/node.cgi", "unknown")
        assert error.value.code == 404
    finally:
        server.shutdown()
        server.server_close()
        thread.join()


@pytest.fixture
def live_cds_launcher(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    private_root = tmp_path / "private"
    private_root.mkdir()
    scripts = {
        "docker": """#!/bin/sh
if [ "${EXISTING_CONTAINER:-}" = 1 ]; then echo existing-container; fi
""",
        "op": """#!/bin/sh
printf '%s\\n' "$1" >> "$OP_CALLS"
case "$1" in
    whoami) [ -z "${OP_SERVICE_ACCOUNT_TOKEN:-}" ] && [ "${OP_SESSION:-}" = fixture-session ] && [ "${FAIL_AUTH:-}" != 1 ] ;;
    signin) [ -z "${OP_SERVICE_ACCOUNT_TOKEN:-}" ] && printf 'fixture-session\\n' ;;
    read)
        [ "${OP_SESSION:-}" = fixture-session ] || [ "${OP_SERVICE_ACCOUNT_TOKEN:-}" = fixture-token ] || exit 1
        case "$6" in
            */cds-credentials.xml) stage=credentials ;;
            */generator.toml) stage=config ;;
            *) exit 1 ;;
        esac
        [ "${FAIL_STAGE:-}" != "$stage" ] || exit 1
        printf 'fixture-%s\\n' "$stage" > "$5"
        chmod 600 "$5"
        ;;
    *) exit 1 ;;
esac
""",
        "devcontainer": """#!/bin/sh
[ -z "${OP_SESSION:-}" ] || exit 1
[ -z "${OP_SERVICE_ACCOUNT_TOKEN:-}" ] || exit 1
[ "${FAIL_STAGE:-}" != up ] || exit 1
printf '%s\\n%s\\n' "$CDS_CREDENTIALS_FILE" "$CDS_CONFIG_FILE" > "$CAPTURE_FILE"
""",
    }
    for name, script in scripts.items():
        target = bin_dir / name
        target.write_text(script)
        target.chmod(0o755)
    env = os.environ.copy()
    for key in ("OP_SESSION", "OP_SERVICE_ACCOUNT_TOKEN", "OP_CONNECT_HOST", "OP_CONNECT_TOKEN"):
        env.pop(key, None)
    env.update(
        PATH=f"{bin_dir}:{env['PATH']}",
        TMPDIR=str(private_root),
        CONFIG_GEN_DIR=str(tmp_path),
        OP_CALLS=str(tmp_path / "op-calls"),
        CAPTURE_FILE=str(tmp_path / "mounts"),
    )
    script = path.parent / "live-cds.sh"

    def run(fetch_only=False, **overrides):
        return subprocess.run(
            ["sh", str(script), *(["--fetch-only"] if fetch_only else []), "op://fixture/item"],
            env={**env, **overrides}, capture_output=True, text=True,
        )

    return run, tmp_path, private_root


def test_live_cds_launcher_fetches_private_files_and_excludes_session(live_cds_launcher):
    run, tmp_path, _ = live_cds_launcher
    result = run()
    assert result.returncode == 0, result.stderr
    credentials, config = [
        Path(value) for value in (tmp_path / "mounts").read_text().splitlines()
    ]
    assert credentials.read_text() == "fixture-credentials\n"
    assert config.read_text() == "fixture-config\n"
    assert credentials.stat().st_mode & 0o777 == 0o600
    assert config.stat().st_mode & 0o777 == 0o600
    assert credentials.parent.stat().st_mode & 0o777 == 0o700
    assert "fixture-session" not in result.stdout + result.stderr


@pytest.mark.parametrize("stage", ["credentials", "config", "up"])
def test_live_cds_launcher_cleans_private_files_on_failure(live_cds_launcher, stage):
    run, _, private_root = live_cds_launcher
    result = run(FAIL_STAGE=stage)
    assert result.returncode != 0
    assert list(private_root.iterdir()) == []
    assert "fixture-session" not in result.stdout + result.stderr


def test_live_cds_launcher_rejects_existing_workspace_container(live_cds_launcher):
    run, tmp_path, private_root = live_cds_launcher
    result = run(EXISTING_CONTAINER="1")
    assert result.returncode != 0
    assert "stale mounts" in result.stderr
    assert not (tmp_path / "op-calls").exists()
    assert list(private_root.iterdir()) == []


def test_live_cds_fetch_only_does_not_launch_or_check_containers(live_cds_launcher):
    run, tmp_path, private_root = live_cds_launcher
    result = run(fetch_only=True, EXISTING_CONTAINER="1")
    assert result.returncode == 0, result.stderr
    assert not (tmp_path / "mounts").exists()
    directories = list(private_root.iterdir())
    assert len(directories) == 1
    assert {file.name for file in directories[0].iterdir()} == {
        "cds-credentials.xml", "generator.toml",
    }


def test_live_cds_launcher_uses_service_account_without_passing_token_to_container(live_cds_launcher):
    run, tmp_path, _ = live_cds_launcher
    result = run(OP_SERVICE_ACCOUNT_TOKEN="fixture-token")
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "op-calls").read_text().splitlines() == ["read", "read"]
    assert "fixture-token" not in result.stdout + result.stderr


def test_live_cds_launcher_rejects_connect_with_service_account(live_cds_launcher):
    run, tmp_path, private_root = live_cds_launcher
    result = run(OP_SERVICE_ACCOUNT_TOKEN="fixture-token", OP_CONNECT_HOST="https://example.test")
    assert result.returncode != 0
    assert "Clear OP_CONNECT_HOST and OP_CONNECT_TOKEN" in result.stderr
    assert not (tmp_path / "op-calls").exists()
    assert list(private_root.iterdir()) == []


@pytest.fixture
def vscode_cds_setup(tmp_path):
    workspace = tmp_path / "workspace"
    script = workspace / ".devcontainer/config-gen/live-cds.sh"
    script.parent.mkdir(parents=True)
    shutil.copyfile(path.parent / "live-cds.sh", script)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "docker").write_text(
        "#!/bin/sh\nif [ \"${EXISTING_CONTAINER:-}\" = 1 ]; then echo existing; fi\n",
    )
    (bin_dir / "op").write_text("""#!/bin/sh
if [ "$1" = account ] && [ "$2" = list ]; then
    [ -z "${OP_SERVICE_ACCOUNT_TOKEN:-}" ] || exit 1
    if [ "${MULTIPLE_ACCOUNTS:-}" = 1 ]; then
        printf '[{"account_uuid":"account123"},{"account_uuid":"other"}]\\n'
    else
        printf '[{"account_uuid":"account123"}]\\n'
    fi
    exit 0
fi
[ "${REJECT_SELECTOR:-}" != 1 ] || [ -z "${OP_ACCOUNT:-}" ] || exit 1
[ -z "${EXPECTED_ACCOUNT:-}" ] || [ "${OP_ACCOUNT:-}" = "$EXPECTED_ACCOUNT" ] || exit 1
case "$1" in
    whoami)
        [ "${OP_SESSION:-}" = fixture-session ] && [ "${FAIL_AUTH:-}" != 1 ]
        ;;
    signin)
        [ "${FAIL_SIGNIN:-}" != 1 ] || exit 1
        if [ "${EMPTY_SESSION:-}" != 1 ]; then printf 'fixture-session\\n'; fi
        ;;
    read)
        [ "${OP_SESSION:-}" = fixture-session ] || [ "${OP_SERVICE_ACCOUNT_TOKEN:-}" = fixture-token ] || exit 1
        [ "${FAIL_READ:-}" != 1 ] || exit 1
        printf 'fixture\\n' > "$5"
        chmod 600 "$5"
        ;;
    *) exit 1 ;;
esac
""")
    for executable in bin_dir.iterdir():
        executable.chmod(0o755)
    private_root = tmp_path / "private"
    private_root.mkdir()
    generator = tmp_path / "config gen \\''$\" checkout"
    generator.mkdir()
    env = os.environ.copy()
    for key in ("OP_SESSION", "OP_SERVICE_ACCOUNT_TOKEN", "OP_CONNECT_HOST", "OP_CONNECT_TOKEN",
                "OP_ACCOUNT", "CONFIG_GEN_DIR", "CDS_CONFIG_FILE", "CDS_CREDENTIALS_FILE"):
        env.pop(key, None)
    env.update(PATH=f"{bin_dir}:{env['PATH']}", TMPDIR=str(private_root))

    def run(item="op://fixture/item", **overrides):
        return subprocess.run(
            ["sh", str(script), "--vscode-setup", item, str(generator)],
            env={**env, **overrides}, capture_output=True, text=True,
        )

    return run, workspace, private_root, generator


def test_vscode_setup_creates_compose_environment_with_private_mounts(vscode_cds_setup):
    run, workspace, private_root, generator = vscode_cds_setup
    result = run()
    assert result.returncode == 0, result.stderr
    env_file = workspace / ".devcontainer/.env"
    assert env_file.stat().st_mode & 0o777 == 0o600
    env_content = env_file.read_text()
    escaped_generator = str(generator).replace("\\", "\\\\").replace('"', '\\"').replace("$", "$$")
    assert f'CONFIG_GEN_DIR="{escaped_generator}"' in env_content
    (private_dir,) = private_root.iterdir()
    assert private_dir.stat().st_mode & 0o777 == 0o700
    for name in ("cds-credentials.xml", "generator.toml"):
        assert (private_dir / name).stat().st_mode & 0o777 == 0o600
        assert str(private_dir / name) in env_content
    assert "fixture-session" not in result.stdout + result.stderr + env_content


def test_vscode_setup_preserves_existing_compose_environment(vscode_cds_setup):
    run, workspace, private_root, _ = vscode_cds_setup
    env_file = workspace / ".devcontainer/.env"
    env_file.write_text("user-owned\n")
    result = run()
    assert result.returncode != 0
    assert env_file.read_text() == "user-owned\n"
    assert list(private_root.iterdir()) == []


def test_vscode_setup_accepts_1password_item_link(vscode_cds_setup):
    run, workspace, _, _ = vscode_cds_setup
    result = run(
        "https://start.1password.com/open/i?a=account123&v=vault123&i=item123&h=example.1password.com",
        REJECT_SELECTOR="1",
    )
    assert result.returncode == 0, result.stderr
    assert (workspace / ".devcontainer/.env").exists()


def test_vscode_setup_uses_service_account_with_item_link(vscode_cds_setup):
    run, workspace, _, _ = vscode_cds_setup
    result = run(
        "https://start.1password.com/open/i?a=account123&v=vault123&i=item123",
        OP_SERVICE_ACCOUNT_TOKEN="fixture-token", REJECT_SELECTOR="1",
    )
    assert result.returncode == 0, result.stderr
    assert "fixture-token" not in result.stdout + result.stderr
    assert "fixture-token" not in (workspace / ".devcontainer/.env").read_text()


def test_vscode_setup_preserves_account_selector_with_multiple_accounts(vscode_cds_setup):
    run, workspace, _, _ = vscode_cds_setup
    result = run(
        "https://start.1password.com/open/i?a=account123&v=vault123&i=item123",
        MULTIPLE_ACCOUNTS="1", EXPECTED_ACCOUNT="account123",
    )
    assert result.returncode == 0, result.stderr
    assert (workspace / ".devcontainer/.env").exists()


def test_vscode_setup_rejects_unconfigured_item_account(vscode_cds_setup):
    run, workspace, private_root, _ = vscode_cds_setup
    result = run("https://start.1password.com/open/i?a=other&v=vault&i=item")
    assert result.returncode != 0
    assert "item account is not configured" in result.stderr
    assert not (workspace / ".devcontainer/.env").exists()
    assert list(private_root.iterdir()) == []


def test_vscode_setup_rejects_malformed_item_link(vscode_cds_setup):
    run, workspace, private_root, _ = vscode_cds_setup
    result = run("https://start.1password.com/open/i?a=account&v=vault&i=item%2Fother")
    assert result.returncode != 0
    assert "Invalid 1Password item link" in result.stderr
    assert not (workspace / ".devcontainer/.env").exists()
    assert list(private_root.iterdir()) == []


@pytest.mark.parametrize("override", [
    {"CDS_CONFIG_FILE": "/existing/config"},
    {"CDS_CREDENTIALS_FILE": "/existing/credentials"},
    {"CONFIG_GEN_DIR": "/another/checkout"},
    {"EXISTING_CONTAINER": "1"},
])
def test_vscode_setup_rejects_stale_mounts(vscode_cds_setup, override):
    run, workspace, private_root, _ = vscode_cds_setup
    result = run(**override)
    assert result.returncode != 0
    assert not (workspace / ".devcontainer/.env").exists()
    assert list(private_root.iterdir()) == []


def test_vscode_setup_cleans_up_if_fetch_fails(vscode_cds_setup):
    run, workspace, private_root, _ = vscode_cds_setup
    result = run(FAIL_READ="1")
    assert result.returncode != 0
    assert not (workspace / ".devcontainer/.env").exists()
    assert list(private_root.iterdir()) == []


def test_vscode_setup_reads_after_signin_even_if_whoami_fails(vscode_cds_setup):
    run, workspace, private_root, _ = vscode_cds_setup
    result = run(FAIL_AUTH="1")
    assert result.returncode == 0, result.stderr
    assert "fixture-session" not in result.stdout + result.stderr
    assert (workspace / ".devcontainer/.env").exists()
    assert len(list(private_root.iterdir())) == 1


@pytest.mark.parametrize(("overrides", "message"), [
    ({"FAIL_SIGNIN": "1"}, "1Password sign-in failed."),
    ({"EMPTY_SESSION": "1"}, "1Password sign-in returned no session token"),
    ({"FAIL_AUTH": "1", "FAIL_READ": "1"}, "1Password identity check failed"),
])
def test_vscode_setup_reports_authentication_failures_without_secrets(
    vscode_cds_setup, overrides, message,
):
    run, workspace, private_root, _ = vscode_cds_setup
    result = run(**overrides)
    assert result.returncode != 0
    assert message in result.stdout + result.stderr
    assert "fixture-session" not in result.stdout + result.stderr
    assert not (workspace / ".devcontainer/.env").exists()
    assert list(private_root.iterdir()) == []


@pytest.fixture
def live_cds_installer(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    home = tmp_path / "home"
    home.mkdir()
    private_root = tmp_path / "private"
    private_root.mkdir()
    payload = tmp_path / "op-payload"
    payload.write_text("""#!/bin/sh
case "$1" in
    --version) echo fixture-version ;;
    whoami) exit 0 ;;
    read) printf 'fixture\\n' > "$5"; chmod 600 "$5" ;;
    *) exit 1 ;;
esac
""")
    scripts = {
        "curl": """#!/bin/sh
out=
while [ "$#" -gt 0 ]; do
    if [ "$1" = --output ]; then out=$2; shift; fi
    shift
done
if [ -n "$out" ]; then : > "$out"; else printf '{"version":"1.2.3"}\\n'; fi
""",
        "gpg": """#!/bin/sh
printf '%s\\n' "$*" >> "$INSTALL_LOG"
if [ "$1" = --homedir ] && [ "$3" = --batch ]; then
    : > "$2/S.gpg-agent"
    : > "$2/S.gpg-agent.browser"
    : > "$2/S.gpg-agent.extra"
    : > "$2/S.gpg-agent.ssh"
fi
case " $* " in
    *" --show-keys "*) printf 'fpr:::::::::3FEF9748469ADBE15DA7CA80AC2D62742012EA22:\\n' ;;
    *" --verify "*) [ "${BAD_SIGNATURE:-}" != 1 ] || exit 1 ;;
esac
""",
        "gpgconf": """#!/bin/sh
printf '%s\\n' "$*" >> "$INSTALL_LOG"
[ "$1" = --homedir ] && [ "$3" = --kill ] && [ "$4" = gpg-agent ]
""",
        "unzip": """#!/bin/sh
for target do :; done
cp "$OP_PAYLOAD" "$target/op"
: > "$target/op.sig"
""",
    }
    for name, script in scripts.items():
        target = bin_dir / name
        target.write_text(script)
        target.chmod(0o755)
    env = os.environ.copy()
    for key in ("OP_SESSION", "OP_SERVICE_ACCOUNT_TOKEN", "OP_CONNECT_HOST", "OP_CONNECT_TOKEN"):
        env.pop(key, None)
    env.update(
        HOME=str(home), TMPDIR=str(private_root),
        PATH=f"{bin_dir}:/usr/bin:/bin",
        OP_PAYLOAD=str(payload), INSTALL_LOG=str(tmp_path / "install-log"),
    )
    script = path.parent / "live-cds.sh"

    def run(answer, **overrides):
        return subprocess.run(
            ["sh", str(script), "--fetch-only", "op://fixture/item"],
            env={**env, **overrides}, input=f"{answer}\n", capture_output=True, text=True,
        )

    return run, tmp_path, home, private_root


def test_live_cds_installs_op_only_after_signature_verification(live_cds_installer):
    run, tmp_path, home, private_root = live_cds_installer
    result = run("y")
    assert result.returncode == 0, result.stderr
    assert (home / ".local/bin/op").stat().st_mode & 0o777 == 0o755
    assert "--verify" in (tmp_path / "install-log").read_text()
    directories = list(private_root.iterdir())
    assert len(directories) == 1
    assert (directories[0] / "cds-credentials.xml").stat().st_mode & 0o777 == 0o600


def test_live_cds_does_not_install_unverified_op(live_cds_installer):
    run, _, home, private_root = live_cds_installer
    result = run("y", BAD_SIGNATURE="1")
    assert result.returncode != 0
    assert not (home / ".local/bin/op").exists()
    assert list(private_root.iterdir()) == []


def test_live_cds_respects_install_decline(live_cds_installer):
    run, tmp_path, home, private_root = live_cds_installer
    result = run("n")
    assert result.returncode != 0
    assert "installation declined" in result.stderr
    assert not (home / ".local/bin/op").exists()
    assert not (tmp_path / "install-log").exists()
    assert list(private_root.iterdir()) == []


def test_generator_setup_clones_pinned_revision_once(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    git = bin_dir / "git"
    git.write_text("""#!/bin/sh
printf '%s\\n' "$1" >> "$GIT_CALLS"
if [ "$1" = clone ]; then
    for arg do target=$arg; done
    mkdir -p "$target"
    exit 0
fi
if [ "$1" = -C ]; then
    case "$3" in
        checkout)
            [ "$5" = "$EXPECTED_REVISION" ] || exit 1
            : > "$2/pyproject.toml"
            : > "$2/uv.lock"
            ;;
        rev-parse) echo "$EXPECTED_REVISION" ;;
        status) : ;;
        *) exit 1 ;;
    esac
    exit 0
fi
exit 1
""")
    git.chmod(0o755)
    home = tmp_path / "home"
    home.mkdir()
    revision = (path.parent / "generator-revision").read_text().strip()
    env = {**os.environ, "HOME": str(home), "PATH": f"{bin_dir}:{os.environ['PATH']}",
           "GIT_CALLS": str(tmp_path / "git-calls"), "EXPECTED_REVISION": revision}
    script = tmp_path / "setup-generator.sh"
    (tmp_path / "generator-revision").write_text(revision + "\n")
    script.write_text(
        (path.parent / "setup-generator.sh").read_text().replace(
            "/opt/metranova-config-gen", str(tmp_path / "mounted-checkout"),
        ),
    )
    for _ in range(2):
        result = subprocess.run(["sh", str(script)], env=env, capture_output=True, text=True)
        assert result.returncode == 0, result.stderr
    calls = (tmp_path / "git-calls").read_text().splitlines()
    assert calls.count("clone") == 1
    target = home / ".cache/metranova-config-gen" / revision
    assert (target / "uv.lock").exists()


def test_generator_runner_finds_user_local_uv_without_path_entry(tmp_path):
    home = tmp_path / "home"
    local_bin = home / ".local/bin"
    local_bin.mkdir(parents=True)
    uv = local_bin / "uv"
    uv.write_text('#!/bin/sh\nprintf "%s\\n" "$@" > "$UV_CALLS"\n')
    uv.chmod(0o755)
    project = tmp_path / "project"
    project.mkdir()
    (project / "pyproject.toml").touch()
    (project / "uv.lock").touch()
    script = tmp_path / "run.sh"
    script.write_text((path.parent / "run.sh").read_text().replace(
        "/opt/metranova-config-gen", str(project),
    ))
    result = subprocess.run(
        ["sh", str(script), "membership-preview"],
        env={**os.environ, "HOME": str(home), "PATH": "/usr/bin:/bin",
             "UV_CALLS": str(tmp_path / "uv-calls")},
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "uv-calls").read_text().splitlines() == [
        "run", "--frozen", "--project", str(project),
        "metranova-config-gen", "membership-preview",
    ]


def test_extension_bootstrap_only_installs_in_devcontainer(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    code = bin_dir / "code"
    code.write_text("""#!/bin/sh
printf '%s\\n' "$1" >> "$CODE_CALLS"
if [ "$1" = --list-extensions ] && [ "${INSTALLED:-}" = 1 ]; then
    echo metranova-local.metranova-live-cds@0.1.4
fi
""")
    code.chmod(0o755)
    env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}",
           "CODE_CALLS": str(tmp_path / "code-calls")}
    package = tmp_path / "extension.vsix"
    package.touch()
    script = tmp_path / "install-extension.sh"
    script.write_text((path.parent / "install-extension.sh").read_text().replace(
        "/tmp/metranova-live-cds-0.1.4.vsix", str(package),
    ))
    result = subprocess.run(["sh", str(script)], env={
        **env, "METRANOVA_CONFIG_GEN_DEVCONTAINER": "",
    }, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert not (tmp_path / "code-calls").exists()
    result = subprocess.run(["sh", str(script)], env={
        **env, "METRANOVA_CONFIG_GEN_DEVCONTAINER": "1", "INSTALLED": "1",
    }, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "code-calls").read_text().splitlines() == ["--list-extensions"]
    result = subprocess.run(["sh", str(script)], env={
        **env, "METRANOVA_CONFIG_GEN_DEVCONTAINER": "1",
    }, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert (tmp_path / "code-calls").read_text().splitlines() == [
        "--list-extensions", "--list-extensions", "--install-extension",
    ]


@pytest.mark.parametrize("scenario", [
    "success", "failure", "preview", "preview-failure", "pending-prompt",
    "pending-ready", "test-live", "test-live-declined", "test-live-failure",
])
def test_vscode_extension_stores_token_only_after_successful_fetch(scenario):
    extension = path.parent / "vscode-extension/extension.js"
    harness = r"""
const Module = require("module");
const { EventEmitter } = require("events");
const original = Module._load;
const commands = {};
const stored = {};
const state = {};
const messages = [];
const output = [];
const calls = [];
const inputs = ["op://fixture/item", "fixture-token"];
const scenario = process.argv[2];
let answerStartup;
let answerReady;
const vscode = {
  workspace: { workspaceFolders: [{ uri: { scheme: "vscode-remote", path: "/app", fsPath: "/app" } }] },
  commands: { registerCommand(name, fn) { commands[name] = fn; return {}; } },
  window: {
    async showInputBox(options) { calls.push({ password: options.password || false }); return inputs.shift(); },
    async showInformationMessage(message) {
      messages.push(message);
      if (scenario === "pending-prompt" && message.startsWith("Configure live CDS")) {
        return new Promise((resolve) => { answerStartup = resolve; });
      }
      if (scenario === "pending-ready" && message.startsWith("Live CDS files are ready")) {
        return new Promise((resolve) => { answerReady = resolve; });
      }
      return "Not now";
    },
    createOutputChannel() { return { show() {}, append(text) { output.push(text); }, dispose() {} }; },
    async showWarningMessage(message) {
      messages.push(message);
      return scenario === "test-live-declined" ? undefined : "Test";
    },
    showErrorMessage(message) { messages.push(message); },
  },
};
const childProcess = {
  spawn(command, args, options) {
    calls.push({ command, args, token: options.env.OP_SERVICE_ACCOUNT_TOKEN,
      connect: options.env.OP_CONNECT_TOKEN });
    const child = new EventEmitter();
    child.stdout = new EventEmitter();
    child.stderr = new EventEmitter();
    child.stdin = new EventEmitter();
    child.stdin.end = () => setImmediate(() => {
      if (scenario === "failure") child.stderr.emit("data", "Failed for fixture-token");
      else child.stdout.emit("data", "Private CDS files: /tmp/fixture\n");
      child.emit("close", scenario === "failure" ? 1 : 0);
    });
    if (args.includes("publish")) setImmediate(() => {
      if (scenario === "preview-failure") child.stderr.emit("data", "preview failed\n");
      else child.stdout.emit("data", "preview complete\n");
      child.emit("close", scenario === "preview-failure" ? 1 : 0);
    });
    if (args[0].endsWith("/test-live.sh")) setImmediate(() => {
      child.stdout.emit("data", "test summary\n");
      child.emit("close", scenario === "test-live-failure" ? 1 : 0);
    });
    return child;
  },
};
Module._load = function(request, parent, isMain) {
  if (request === "vscode") return vscode;
  if (request === "node:child_process") return childProcess;
  if (request === "node:fs/promises") return { constants: { X_OK: 1 }, access: async () => {} };
  return original.apply(this, arguments);
};
process.env.METRANOVA_CONFIG_GEN_DEVCONTAINER = "1";
process.env.OP_CONNECT_TOKEN = "unrelated-connect-token";
const context = {
  subscriptions: [],
  secrets: {
    async get(key) { return stored[key]; },
    async store(key, value) { stored[key] = value; },
    async delete(key) { delete stored[key]; },
  },
  workspaceState: {
    get(key, fallback) { return state[key] ?? fallback; },
    async update(key, value) { state[key] = value; },
  },
};
require(process.argv[1]).activate(context);
setImmediate(async () => {
  const configuring = commands["metranovaLiveCds.configure"]();
  if (scenario === "pending-ready") {
    while (!answerReady) await new Promise((resolve) => setImmediate(resolve));
    await commands["metranovaLiveCds.preview"]();
    answerReady("Preview");
  }
  await configuring;
  if (scenario === "pending-prompt") {
    answerStartup("Configure");
    await new Promise((resolve) => setImmediate(resolve));
  }
  if (scenario === "preview" || scenario === "preview-failure") await commands["metranovaLiveCds.preview"]();
  if (scenario.startsWith("test-live")) await commands["metranovaLiveCds.test"]();
  console.log(JSON.stringify({ stored, state, messages, calls, output }));
});
"""
    result = subprocess.run(
        ["node", "-e", harness, str(extension), scenario],
        capture_output=True, text=True, check=True,
    )
    output = json.loads(result.stdout)
    assert output["calls"][1]["password"] is True
    process_call = output["calls"][2]
    assert process_call["command"] == "sh"
    assert "fixture-token" not in process_call["args"]
    assert process_call["token"] == "fixture-token"
    assert process_call.get("connect") is None
    assert "fixture-token" not in " ".join(output["messages"])
    if scenario in {"pending-prompt", "pending-ready"}:
        assert not any("already in progress" in message for message in output["messages"])
        assert len(output["calls"]) == (4 if scenario == "pending-ready" else 3)
    if scenario == "failure":
        assert output["stored"] == {}
        assert "attachment fetch failed" in " ".join(output["messages"])
    else:
        assert list(output["stored"].values()) == ["fixture-token"]
        assert "/tmp/fixture" in output["state"].values()
    if scenario in {"preview", "preview-failure", "pending-ready"}:
        preview_call = output["calls"][3]
        assert preview_call["args"][1] == "publish"
        assert "--apply" not in preview_call["args"]
        assert "--api-url" not in preview_call["args"]
        assert preview_call.get("token") is None
        log = "".join(output["output"])
        assert "Starting Helm-style configuration dry run" in log
        if scenario == "preview-failure":
            assert "preview failed" in log
            assert "Success:" not in log
            assert "Configuration preview failed" in " ".join(output["messages"])
        else:
            assert "preview complete" in log
            assert "Success: generated nonempty configuration" in log
            assert "Telegraf validation and deployment were not checked" in log
    if scenario.startswith("test-live"):
        assert any("sends SNMP requests" in message for message in output["messages"])
        if scenario == "test-live-declined":
            assert len(output["calls"]) == 3
        else:
            test_call = output["calls"][3]
            assert test_call["args"][0].endswith("/test-live.sh")
            assert test_call["args"][1] == "/tmp/fixture"
            assert test_call.get("token") is None
            assert test_call.get("connect") is None
            assert output["output"] == ["test summary\n"]
            if scenario == "test-live-failure":
                assert "Live Telegraf test failed" in " ".join(output["messages"])


@pytest.mark.parametrize("scenario", ["success", "telegraf-error", "no-metrics", "generate-error"])
def test_live_telegraf_runner_reports_errors_and_preserves_private_diagnostics(tmp_path, scenario):
    scripts = tmp_path / "scripts"
    scripts.mkdir()
    runner = scripts / "test-live.sh"
    shutil.copyfile(path.parent / "test-live.sh", runner)
    shutil.copyfile(path.parent / "summarize-live.py", scripts / "summarize-live.py")
    generator = scripts / "run.sh"
    generator.write_text("""#!/bin/sh
if [ "$SCENARIO" = generate-error ]; then echo "private detail" >&2; exit 1; fi
while [ "$#" -gt 0 ]; do
    if [ "$1" = --output ]; then
        shift
        printf '[[inputs.snmp]]\\nagents = ["udp://192.0.2.1:161"]\\ntags = { network = "fixture", device = "device" }\\n' > "$1"
        break
    fi
    shift
done
""")
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    telegraf = bin_dir / "telegraf"
    telegraf.write_text("""#!/bin/sh
if [ "$SCENARIO" != no-metrics ]; then echo '> snmp,network=fixture,device=device value=1'; fi
if [ "$SCENARIO" = telegraf-error ]; then echo 'E! udp://192.0.2.1:161: private device error' >&2; fi
exit 0
""")
    telegraf.chmod(0o755)
    attachments = tmp_path / "attachments"
    attachments.mkdir()
    (attachments / "generator.toml").touch()
    (attachments / "cds-credentials.xml").touch()
    private = tmp_path / "private"
    private.mkdir()
    result = subprocess.run(
        ["sh", str(runner), str(attachments)],
        env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}",
             "TMPDIR": str(private), "SCENARIO": scenario},
        capture_output=True, text=True,
    )
    assert "private metric" not in result.stdout
    assert "private device error" not in result.stderr
    remaining = list(private.iterdir())
    if scenario == "success":
        assert result.returncode == 0
        assert "1 with metrics and no attributed errors" in result.stdout
        assert "Metric lines: 1; Telegraf error lines: 0" in result.stdout
        assert not remaining
    else:
        assert result.returncode != 0
        assert "Private diagnostics:" in result.stderr
        assert len(remaining) == 1
        assert remaining[0].stat().st_mode & 0o777 == 0o700
        files = list(remaining[0].iterdir())
        assert [f.name for f in files] == ["diagnostics.log"]
        assert files[0].stat().st_mode & 0o777 == 0o600


def test_live_summary_deduplicates_and_reports_ambiguous_device_results(capsys):
    spec = importlib.util.spec_from_file_location("live_summary", path.parent / "summarize-live.py")
    summary = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(summary)

    def item(device, agent):
        return {"tags": {"network": "fixture network", "device": device}, "agents": [agent]}

    first = "udp://192.0.2.1:161"
    shared = "udp://192.0.2.4:161"
    config = {"inputs": {"snmp": [
        item("first", first), item("first", first),
        item("second", "udp://192.0.2.2:161"),
        item("third", "udp://192.0.2.3:161"),
        item("fourth", shared), item("fifth", shared),
        item("sixth", "udp://192.0.2.6:161"),
    ]}}
    metrics = [
        r"> snmp,network=fixture\ network,device=first value=1 1",
        r"> snmp,network=fixture\ network,device=second value=1 1",
        r"> snmp,network=unknown,device=unknown value=1 1",
    ]
    log = [
        f"E! {first}: timeout",
        f"E! {first}: connection refused",
        "E! udp://192.0.2.3:161: unexpected error",
        f"E! {shared}: timeout",
        "E! unrelated failure",
    ]
    assert summary.summarize(config, metrics, log) == (3, 5)
    output = capsys.readouterr().out
    assert "6 configured; 1 with metrics and no attributed errors" in output
    assert "1 timeout; 1 connection refused; 1 other errors; 1 without an attributed result" in output
    assert "metrics and errors or ambiguous errors: 1" in output
    assert "devices with ambiguous error attribution: 2" in output
    assert "Unattributed metric lines: 1; unattributed error lines: 1" in output
    assert first not in output
