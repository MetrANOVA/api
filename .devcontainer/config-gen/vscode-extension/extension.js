"use strict";

const vscode = require("vscode");
const { spawn } = require("node:child_process");
const fs = require("node:fs/promises");
const path = require("node:path");

const tokenKey = "metranova.liveCds.serviceAccountToken";
const itemKey = "metranova.liveCds.item";
const directoryKey = "metranova.liveCds.directory";

function workspace() {
  if (process.env.METRANOVA_CONFIG_GEN_DEVCONTAINER !== "1") return undefined;
  const folders = vscode.workspace.workspaceFolders || [];
  return folders.find((folder) => folder.uri.path === "/app");
}

async function opInstalled() {
  const candidates = [
    ...String(process.env.PATH || "").split(path.delimiter).map((dir) => path.join(dir, "op")),
    path.join(process.env.HOME || "", ".local/bin/op"),
  ];
  for (const candidate of candidates) {
    try {
      await fs.access(candidate, fs.constants.X_OK);
      return true;
    } catch (error) {
      if (error.code !== "ENOENT" && error.code !== "EACCES" && error.code !== "ENOTDIR") {
        throw error;
      }
    }
  }
  return false;
}

function fetchFiles(script, item, token) {
  return new Promise((resolve, reject) => {
    const env = { ...process.env, OP_SERVICE_ACCOUNT_TOKEN: token };
    delete env.OP_CONNECT_HOST;
    delete env.OP_CONNECT_TOKEN;
    delete env.OP_ACCOUNT;
    delete env.OP_SESSION;
    const child = spawn("sh", [script, "--fetch-only", item], { env, stdio: ["pipe", "pipe", "pipe"] });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (chunk) => { stdout += chunk; });
    child.stderr.on("data", (chunk) => { stderr += chunk; });
    child.on("error", reject);
    child.stdin.on("error", (error) => {
      if (error.code !== "EPIPE") reject(error);
    });
    child.on("close", (code) => {
      if (code !== 0) {
        const detail = stderr.replaceAll(token, "[redacted]").trim();
        reject(new Error(`1Password attachment fetch failed${detail ? `: ${detail}` : "."}`));
        return;
      }
      const match = stdout.match(/^Private CDS files: (.+)$/m);
      if (!match) {
        reject(new Error("1Password attachment fetch did not report its private directory."));
        return;
      }
      resolve(match[1]);
    });
    child.stdin.end("y\n");
  });
}

async function configure(context) {
  const folder = workspace();
  if (!folder) {
    throw new Error("Open the API workspace in the config-gen devcontainer first.");
  }
  const item = await vscode.window.showInputBox({
    title: "Live CDS 1Password item",
    prompt: "Enter the item link or op://vault/item reference",
    value: context.workspaceState.get(itemKey, ""),
    ignoreFocusOut: true,
  });
  if (item === undefined) return;
  if (!item.trim()) throw new Error("A 1Password item reference is required.");
  const token = await vscode.window.showInputBox({
    title: "1Password service account token",
    prompt: "Enter a token with read access to the item's vault",
    password: true,
    ignoreFocusOut: true,
  });
  if (token === undefined) return;
  if (!token.trim()) throw new Error("A 1Password service account token is required.");
  return prepare(context, folder, item.trim(), token, true);
}

async function prepare(context, folder, item, token, save) {
  if (!await opInstalled()) {
    const answer = await vscode.window.showInformationMessage(
      "Install the signature-verified 1Password CLI in this container's user account?",
      { modal: true }, "Install",
    );
    if (answer !== "Install") return;
  }
  const script = path.join(folder.uri.fsPath, ".devcontainer/config-gen/live-cds.sh");
  const directory = await fetchFiles(script, item, token);
  try {
    if (save) {
      await context.secrets.store(tokenKey, token);
      await context.workspaceState.update(itemKey, item);
    }
    await context.workspaceState.update(directoryKey, directory);
  } catch (error) {
    throw new Error(`Could not save live CDS setup. Private files remain in ${directory}: ${error.message}`);
  }
  return directory;
}

async function preview(context) {
  const folder = workspace();
  const directory = context.workspaceState.get(directoryKey);
  if (!folder || !directory) {
    throw new Error("Configure live CDS in the config-gen devcontainer before previewing.");
  }
  const env = { ...process.env };
  delete env.OP_SERVICE_ACCOUNT_TOKEN;
  delete env.OP_SESSION;
  const args = [
    path.join(folder.uri.fsPath, ".devcontainer/config-gen/run.sh"),
    "publish",
    "--config", path.join(directory, "generator.toml"),
    "--credentials", path.join(directory, "cds-credentials.xml"),
    "--secret-name", "preview",
    "--namespace", "local",
  ];
  const output = vscode.window.createOutputChannel("MetrANOVA Live CDS");
  context.subscriptions.push(output);
  output.show();
  output.append("Starting Helm-style configuration dry run (configured inventory cache may be used).\n");
  await new Promise((resolve, reject) => {
    const child = spawn("sh", args, { env, stdio: ["ignore", "pipe", "pipe"] });
    child.stdout.on("data", (chunk) => output.append(chunk.toString()));
    child.stderr.on("data", (chunk) => output.append(chunk.toString()));
    child.on("error", reject);
    child.on("close", (code) => {
      if (code === 0) resolve();
      else reject(new Error("Configuration preview failed; see the MetrANOVA Live CDS output."));
    });
  });
  output.append(
    "Success: generated nonempty configuration and validated its TOML syntax.\n" +
    "No Kubernetes resources were accessed or changed; no configuration was published.\n" +
    "Telegraf validation and deployment were not checked.\n",
  );
  vscode.window.showInformationMessage(
    "Live CDS configuration dry run completed. Review the output.", "Test live devices",
  ).then((choice) => {
    if (choice === "Test live devices") {
      return vscode.commands.executeCommand("metranovaLiveCds.test");
    }
  }).then(undefined, report);
}

async function testLive(context) {
  const folder = workspace();
  const directory = context.workspaceState.get(directoryKey);
  if (!folder || !directory) {
    throw new Error("Configure live CDS in the config-gen devcontainer before testing.");
  }
  const choice = await vscode.window.showWarningMessage(
    "Run one Telegraf test gather against the configured live devices? This sends SNMP requests.",
    { modal: true }, "Test",
  );
  if (choice !== "Test") return;
  const env = { ...process.env };
  delete env.OP_SERVICE_ACCOUNT_TOKEN;
  delete env.OP_CONNECT_TOKEN;
  delete env.OP_SESSION;
  const output = vscode.window.createOutputChannel("MetrANOVA Live CDS");
  context.subscriptions.push(output);
  output.show();
  await new Promise((resolve, reject) => {
    const child = spawn("sh", [path.join(folder.uri.fsPath, ".devcontainer/config-gen/test-live.sh"), directory], {
      env, stdio: ["ignore", "pipe", "pipe"],
    });
    child.stdout.on("data", (chunk) => output.append(chunk.toString()));
    child.stderr.on("data", (chunk) => output.append(chunk.toString()));
    child.on("error", reject);
    child.on("close", (code) => {
      if (code === 0) resolve();
      else reject(new Error("Live Telegraf test failed; see the MetrANOVA Live CDS output."));
    });
  });
  vscode.window.showInformationMessage("Live Telegraf test completed. Review the output.");
}

async function forget(context) {
  await context.secrets.delete(tokenKey);
  await context.workspaceState.update(itemKey, undefined);
  const directory = context.workspaceState.get(directoryKey);
  await context.workspaceState.update(directoryKey, undefined);
  vscode.window.showInformationMessage(
    directory
      ? `Token forgotten. Remove the private CDS files in ${directory} when no longer needed.`
      : "Live CDS token forgotten.",
  );
}

function report(error) {
  vscode.window.showErrorMessage(`MetrANOVA Live CDS: ${error.message}`);
}

function activate(context) {
  let busy = false;
  let configureRequested = false;
  let commandGeneration = 0;
  async function run(action, showReady = false) {
    if (busy) {
      vscode.window.showWarningMessage("Live CDS setup is already in progress.");
      return;
    }
    busy = true;
    let directory;
    try {
      directory = await action();
    } catch (error) {
      report(error);
    } finally {
      busy = false;
    }
    if (showReady && directory) {
      const generation = commandGeneration;
      try {
        const choice = await vscode.window.showInformationMessage(
          `Live CDS files are ready in ${directory}.`, "Preview",
        );
        if (choice === "Preview" && generation === commandGeneration) {
          await run(() => preview(context));
        }
      } catch (error) {
        report(error);
      }
    }
  }
  context.subscriptions.push(
    vscode.commands.registerCommand("metranovaLiveCds.configure", () => {
      configureRequested = true;
      commandGeneration += 1;
      return run(() => configure(context), true);
    }),
    vscode.commands.registerCommand("metranovaLiveCds.forget", () => {
      commandGeneration += 1;
      return run(() => forget(context));
    }),
    vscode.commands.registerCommand("metranovaLiveCds.preview", () => {
      commandGeneration += 1;
      return run(() => preview(context));
    }),
    vscode.commands.registerCommand("metranovaLiveCds.test", () => {
      commandGeneration += 1;
      return run(() => testLive(context));
    }),
  );
  const folder = workspace();
  if (!folder) return;
  async function startup() {
    const token = await context.secrets.get(tokenKey);
    const item = context.workspaceState.get(itemKey);
    if (configureRequested) return;
    if (token && item) {
      await run(() => prepare(context, folder, item, token, false), true);
      return;
    }
    const answer = await vscode.window.showInformationMessage(
      "Configure live CDS for this devcontainer?", "Configure", "Not now",
    );
    if (answer === "Configure" && !configureRequested) await run(() => configure(context), true);
  }
  startup().catch(report);
}

module.exports = { activate };
