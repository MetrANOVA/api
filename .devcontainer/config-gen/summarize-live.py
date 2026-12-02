import re
import sys
import tomllib
from collections import defaultdict
from pathlib import Path


def split_unescaped(value, separator):
    parts = [""]
    escaped = False
    for char in value:
        if escaped:
            parts[-1] += "\\" + char
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == separator:
            parts.append("")
        else:
            parts[-1] += char
    if escaped:
        parts[-1] += "\\"
    return parts


def metric_device(line):
    if not line.startswith("> "):
        return None
    tagset = split_unescaped(line[2:], " ")[0]
    tags = {}
    for item in split_unescaped(tagset, ",")[1:]:
        if "=" in item:
            key, value = item.split("=", 1)
            tags[key] = re.sub(r"\\(.)", r"\1", value)
    if "network" not in tags or "device" not in tags:
        return None
    return tags["network"], tags["device"]


def summarize(config, metrics, log):
    agents = defaultdict(set)
    devices = set()
    for item in config["inputs"]["snmp"]:
        identity = item["tags"]["network"], item["tags"]["device"]
        devices.add(identity)
        for agent in item["agents"]:
            agents[agent].add(identity)
    if not devices or not agents:
        raise ValueError("Generated configuration has no SNMP devices or agents")

    measured = set()
    metric_lines = 0
    unattributed_metrics = 0
    for line in metrics:
        if not line.startswith("> "):
            continue
        metric_lines += 1
        identity = metric_device(line)
        if identity in devices:
            measured.add(identity)
        else:
            unattributed_metrics += 1

    categories = defaultdict(set)
    ambiguous = set()
    unattributed_errors = 0
    error_lines = 0
    patterns = [
        (re.compile(re.escape(agent) + r"(?![0-9])"), identities)
        for agent, identities in agents.items()
    ]
    for line in log:
        if not re.search(r"(^|\s)E!(\s|$)", line):
            continue
        error_lines += 1
        matches = set()
        for pattern, identities in patterns:
            if pattern.search(line):
                matches.update(identities)
        if not matches:
            unattributed_errors += 1
            continue
        if len(matches) > 1:
            ambiguous.update(matches)
            continue
        category = (
            "timeout" if re.search(r"timed? ?out|timeout", line, re.I) else
            "connection refused" if re.search(r"connection refused", line, re.I) else
            "other errors"
        )
        categories[category].update(matches)

    failed = set().union(*categories.values())
    uncertain = failed | ambiguous
    print(
        f"Devices: {len(devices)} configured; {len(measured - uncertain)} with metrics "
        f"and no attributed errors; {len(categories['timeout'])} timeout; "
        f"{len(categories['connection refused'])} connection refused; "
        f"{len(categories['other errors'])} other errors; "
        f"{len(devices - measured - uncertain)} without an attributed result."
    )
    if measured & uncertain or ambiguous:
        print(
            f"Devices with metrics and errors or ambiguous errors: {len(measured & uncertain)}; "
            f"devices with ambiguous error attribution: {len(ambiguous)}."
        )
    if unattributed_metrics or unattributed_errors:
        print(
            f"Unattributed metric lines: {unattributed_metrics}; "
            f"unattributed error lines: {unattributed_errors}."
        )
    print(f"Metric lines: {metric_lines}; Telegraf error lines: {error_lines}.")
    print("Error categories can overlap; device identities are network and name.")
    return metric_lines, error_lines


def main():
    if len(sys.argv) != 4:
        raise SystemExit("Usage: summarize-live.py CONFIG METRICS DIAGNOSTICS")
    with Path(sys.argv[1]).open("rb") as stream:
        config = tomllib.load(stream)
    with Path(sys.argv[2]).open() as metrics, Path(sys.argv[3]).open() as log:
        summarize(config, metrics, log)


if __name__ == "__main__":
    main()
