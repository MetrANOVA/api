# Config-gen development

This optional devcontainer uses config-gen and the API's
local ClickHouse, Kafka, Telegraf, and SNMP simulator. It supports the
config-gen membership workflow and a Helm-style generator dry run, without
accessing Kubernetes. The fixture CDS service is unauthenticated, is only
reachable on the Compose network, and implements only the discovery calls used
here. It does not test CDS authentication.

## Setup

The container automatically clones config-gen at the pinned revision during
creation. Git access to `github.grnoc.iu.edu` is required; VS Code can forward
an existing Git credential helper or SSH agent. To use a different local
checkout instead, set `CONFIG_GEN_DIR` to its absolute host path in the
environment or the ignored `.devcontainer/.env` file before opening the
container. Compose reads the file before startup; previously exported variables
take precedence. The checkout must include `pyproject.toml` and `uv.lock`.
The pinned generator commit is in `generator-revision`; the pipeline commit is
in `docker-compose.yml`. Set the Telegraf version once at the top of
`.devcontainer/docker-compose.yml`. Rebuild after changing these pins.
Select `.devcontainer/config-gen/devcontainer.json` when reopening the API
checkout in a container. An overridden generator checkout is mounted
read-only; its Python environment is created in the container user's cache.
The pipeline is built from a pinned Git revision, without requiring the
pipeline submodule. The API starts automatically. Telegraf configuration
fragments use a dedicated Compose volume and group; no host group ID is needed.
Members of that group can read generated SNMP communities. Compose 2.24.4 or
later is required. The regular devcontainer's host-mounted Telegraf directory
instead uses the group inherited by newly created files (`TELEGRAF_CONFIG_GID`
defaults to `auto`); the config-gen overlay explicitly uses group 1000.

In another terminal, create the fixture resource type and collector once. These
are explicit writes to the devcontainer API and fail if the names already
exist; they do not overwrite existing records.

```sh
curl --fail-with-body -X POST http://127.0.0.1:8000/type/ -H 'Content-Type: application/json' -d '{"name":"Config Gen Dev Probe","identifier":["device"],"ttl":"1 DAY","data_fields":[{"field_name":"device","field_type":"String","nullable":false},{"field_name":"uptime","field_type":"UInt64","nullable":true}]}'
```

```sh
curl --fail-with-body -X POST http://127.0.0.1:8000/collector/resource_configurations -H 'Content-Type: application/json' -d '{"name":"Config Gen Dev Probe","resource_type":"config_gen_dev_probe","collector_plugin":"telegraf_vscode","source":"Config Gen Fixture","source_id":"config_gen_dev_probe","interval":60,"timeout":5,"field_mappings":{"uptime":{"oid":"1.3.6.1.2.1.1.3.0"}}}'
```

Preview first, then explicitly apply only if the preview is acceptable:

```sh
sh .devcontainer/config-gen/run.sh membership-preview --config /app/.devcontainer/config-gen/simulator.toml --credentials /app/.devcontainer/config-gen/simulator-credentials.xml --api-url http://127.0.0.1:8000
```

```sh
sh .devcontainer/config-gen/run.sh membership-apply --config /app/.devcontainer/config-gen/simulator.toml --credentials /app/.devcontainer/config-gen/simulator-credentials.xml --api-url http://127.0.0.1:8000
```

Run preview again to inspect the resulting membership. Apply validates the
complete Telegraf configuration by polling the selected device, then atomically
publishes a mode-0640 fragment keyed by collector ID. Telegraf watches this
directory; an apply response does not itself prove the watch reload or data
ingestion. The devcontainer's pre-seeded, unowned simulator node may be adopted
by the fixture network during apply. Avoid concurrent applies. Existing legacy fragments containing
`[agent]` or outputs may conflict with the base configuration and must be
reviewed before using this path; the integration does not delete them.

## Real CDS from VS Code

The config-gen devcontainer can fetch live CDS files inside the container
using an approved 1Password service account; no 1Password desktop app or
host-side CLI sign-in is required. The account must have read access to the
vault containing the two attachments. Built-in Personal, Private, Employee,
and default Shared vaults cannot be granted service-account access.

1. Reopen the API checkout in the **MetrANOVA API + config-gen** devcontainer.
2. Allow automatic tasks for the trusted workspace when VS Code prompts.
   The task installs the locally built live-CDS extension if needed.
3. When prompted, choose **Configure**, provide the item link or
   `op://vault/item` reference, and enter the service account token in the
   masked prompt. Approve installing the signature-verified 1Password CLI in
   the container if prompted. The extension stores the token using VS Code
   SecretStorage, not in the repository or Compose environment. Choose
   **Preview** to run a dry run of the Helm generator's publish workflow.
   This contacts the real CDS endpoint specified in the credentials, generates
   and checks nonempty TOML, and does not contact Kubernetes or the local API.
   If the generator TOML configures an inventory cache, it may read or update
   that local cache. This does not validate the configuration with Telegraf.

The extension fetches `cds-credentials.xml` and `generator.toml` into a
mode-0700 private directory in the container and shows its path. The files are
mode 0600. It fetches fresh files on subsequent connections when the token
and item reference are available. Each fetch creates a new private directory;
remove old directories when they are no longer needed. Use **MetrANOVA: Configure
Live CDS** to change the item or token, and **MetrANOVA: Forget Live CDS
Token** to remove the stored token; forgetting it does not delete fetched
files. VS Code SecretStorage protection depends on the client and platform's
secret-storage configuration.

The **MetrANOVA: Preview Live CDS Configuration** command can repeat the
dry run. It does not publish or display the generated configuration. The API
membership workflow described below is separate and requires existing local
resource configurations.

After preview, choose **Test live devices**, or run **MetrANOVA: Test Live CDS
Configuration**. After confirmation, Telegraf performs one SNMP gather against
the configured devices without publishing or using outputs. This can contact
real devices and may use the configured inventory cache. The test summarizes
devices by network and name, along with metric and error counts. Error
categories can overlap; shared targets or unrecognized log lines are reported
as ambiguous or unattributed rather than assigned to a specific device.
Telegraf can exit successfully even when collection fails.
On failure, the output points to a private diagnostic log that may contain
device information and should be removed when no longer needed. The test does
not verify ingestion or deployment.

## Real CDS with host-provided files

The Compose overlay mounts the private generator TOML and CDS XML credential
files, when configured, read-only at `/tmp/metranova-live-cds.toml` and
`/tmp/metranova-cds-credentials.xml`. The VS Code task below configures these
mounts. For a manual launch, set `CDS_CONFIG_FILE` and `CDS_CREDENTIALS_FILE`
to absolute host paths before launching VS Code or the devcontainer CLI. If
unset, `/dev/null` is mounted instead and the simulator workflow remains
unchanged. The files must exist and be readable by the container's `vscode`
user. Do not put them in the repository, image, logs, or fixture.

For `cds-credentials.xml` and `generator.toml` attachments in one 1Password
item, use VS Code's Dev Containers extension:

1. Open the API checkout locally in VS Code and check out config-gen separately.
2. Select **Terminal: Run Task**, then **Config-gen: Prepare live CDS**. Enter
   the 1Password item link or `op://vault/item` reference and the absolute path
   to the config-gen checkout. In the task terminal, approve CLI installation
   if needed and complete 1Password sign-in.
3. Run **Dev Containers: Reopen in Container** and select **MetrANOVA API +
   config-gen** if prompted. VS Code starts the services and opens the container.

The task writes a mode-0600 `.devcontainer/.env` containing mount paths and
the Telegraf group ID; Docker Compose reads it when VS Code starts the container.
The config-gen overlay uses its own Telegraf volume and group instead of the
group specified by this older host-side helper.
It refuses to overwrite an existing `.env` or prepare new files while a
workspace devcontainer exists. Previously exported Compose variables can
override this file, so clear conflicting variables before starting VS Code.
An existing 1Password CLI account or desktop integration must already be set up;
the task does not add accounts. Alternatively, an approved 1Password service
account with read access to the item's vault can authenticate without a desktop
app: make `OP_SERVICE_ACCOUNT_TOKEN` available in the environment of the VS
Code process that runs the task. Exporting it in an already-open terminal does
not update VS Code's task environment. Clear `OP_CONNECT_HOST` and
`OP_CONNECT_TOKEN` when using a service account, and avoid putting the token in
shell history, workspace files, or `.env`. The task does not write the token to
the Compose environment file or pass it to the launched devcontainer.
The item link's account identifier is not checked in service-account mode;
vault and item access are determined by the token.
Docker and Compose must be installed, but the
standalone devcontainer CLI is not required for this VS Code flow.

The task prints the private directory path. After stopping and removing the
devcontainer, remove the two files and that directory, then remove the
task-created `.devcontainer/.env` before preparing a different setup. If the
host clears temporary files, remove the task-created `.env` and run the task
again. Do not remove an `.env` belonging to another setup.

Alternatively, install the host's `docker` and `devcontainer` CLIs, then launch
from a terminal where you can complete 1Password authentication or have set
`OP_SERVICE_ACCOUNT_TOKEN` securely:

```sh
sh .devcontainer/config-gen/live-cds.sh 'op://<vault>/<item>'
```

Replace the reference with the approved vault and item, or provide a 1Password
item link. The helper fetches both files into a new private directory with mode
0600, then starts the devcontainer with read-only mounts. It refuses to reuse an existing workspace
devcontainer because its mounts might point to older files. The container
reads the resulting XML; it does not access 1Password. The helper prints the
private directory path: after stopping and removing the devcontainer, remove
those two files and the directory. If launch fails, the helper removes its
files; a partially created container may still need inspection. This command
starts the normal devcontainer services and uses their configured ports and
volumes.

If `op` is missing, the helper offers to install the official, signature-verified
Linux CLI to `~/.local/bin` without sudo. Installation requires `curl`, `gpg`,
`gpgconf`, `unzip`, `python3`, `awk`, and `install`; other platforms and architectures
need a [manual installation](https://www.1password.dev/cli/get-started/).
The shell's PATH is not changed permanently.

To fetch the files without starting any containers, use
`sh .devcontainer/config-gen/live-cds.sh --fetch-only 'op://<vault>/<item>'`.
Set `CDS_CREDENTIALS_FILE` and `CDS_CONFIG_FILE` to the two files in the
printed directory before launching the devcontainer separately.

Once the API is ready, preview using the mounted files and the approved
CDS endpoint specified by your XML credentials:

```sh
sh .devcontainer/config-gen/run.sh membership-preview --config /tmp/metranova-live-cds.toml --credentials /tmp/metranova-cds-credentials.xml --api-url http://127.0.0.1:8000
```

Map profiles only to existing collector configurations intended for generator
ownership. Preview performs CDS/API reads; inspect removals and ownership
conflicts before separately running `membership-apply`, which can change API
memberships and poll selected real devices during configuration validation.
Do not run apply until the target CDS and API are approved. The fixture
configuration and credentials must never be used for real CDS.

The API must have the nodes, collector configuration, and membership tables
and ownership columns provisioned before preview. Reads fail if schema is
missing; they do not create or migrate it. Older deployed API versions may
still perform schema setup during reads.
