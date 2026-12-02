import asyncio
import os
from unittest.mock import AsyncMock

import pytest

from kubernetes_asyncio.client.exceptions import ApiException

from admin_api.collector.model import FieldConfig, ResourceConfiguration
from admin_api.collector.plugins.telegraf import (
    TelegrafError,
    TelegrafKube,
    TelegrafVscode,
)
from admin_api.nodes.model import Node


class DummyCoreV1Api:
    """Records patch/create calls; optionally simulates a missing ConfigMap."""

    def __init__(self, missing=False):
        self.missing = missing
        self.patch_calls = []
        self.create_calls = []

    async def patch_namespaced_config_map(self, name, namespace, body):
        self.patch_calls.append((name, namespace, body))
        if self.missing:
            raise ApiException(status=404, reason="Not Found")

    async def create_namespaced_config_map(self, namespace, body):
        self.create_calls.append((namespace, body))


def _config(**overrides) -> ResourceConfiguration:
    defaults = dict(
        id="example_cpu",
        ref="example_cpu__v1",
        name="example cpu",
        resource_type="cpu",
        collector_plugin="telegraf_kube",
        interval=10,
        timeout=15,
        field_mappings={
            "usage": FieldConfig(oid=".1.3.6.1.2.1.2.2.1.10"),
        },
    )
    defaults.update(overrides)
    return ResourceConfiguration(**defaults)


def _node(**overrides) -> Node:
    defaults = dict(
        node_id="n1",
        host="10.0.0.1",
        port=161,
        community="public",
        name="rtr-1",
        make="Cisco",
        model="ASR9000",
    )
    defaults.update(overrides)
    return Node(**defaults)


# --------------------------------------------------------------------------
# generate_telegraf_config
# --------------------------------------------------------------------------


def test_generate_telegraf_config_without_nodes_has_no_snmp_inputs():
    config = TelegrafVscode().generate_telegraf_config(_config(), nodes=[])

    assert config["inputs"]["snmp"] == []
    # the shell of the config is still there


@pytest.mark.parametrize("plugin", [TelegrafVscode(), TelegrafKube()])
def test_render_without_nodes_produces_empty_fragment(plugin):
    assert asyncio.run(plugin.render_config(_config(), [])) == ""


def test_generate_telegraf_config_one_block_per_community():
    nodes = [
        _node(node_id="a", host="10.0.0.1", community="public"),
        _node(node_id="b", host="10.0.0.2", community="public"),
        _node(node_id="c", host="10.0.0.3", community="private"),
    ]

    blocks = TelegrafVscode().generate_telegraf_config(_config(), nodes=nodes)[
        "inputs"
    ]["snmp"]

    assert [b["community"] for b in blocks] == ["private", "public"]
    assert blocks[1]["agents"] == ["udp://10.0.0.1:161", "udp://10.0.0.2:161"]
    assert blocks[0]["agents"] == ["udp://10.0.0.3:161"]
    assert blocks == TelegrafVscode().generate_telegraf_config(
        _config(), nodes=list(reversed(nodes)),
    )["inputs"]["snmp"]


def test_generate_telegraf_config_carries_field_and_table_mappings():
    config = _config(
        resource_type="interface",
        field_mappings={
            "intf": FieldConfig(oid=".1.3.6.1.2.1.2.2.1.2", is_tag=True),
            "input": FieldConfig(oid=".1.3.6.1.2.1.2.2.1.10"),
        },
    )

    block = TelegrafVscode().generate_telegraf_config(config, nodes=[_node()])[
        "inputs"
    ]["snmp"][0]

    assert block["agent_host_tag"] == "device"
    table = block["table"][0]
    assert table["name"] == "interface"
    assert {f["name"] for f in table["field"]} == {"intf", "input"}


def test_generate_telegraf_config_names_scalar_discovery_probe_by_resource_type():
    config = _config(
        resource_type="discovery_probe",
        field_mappings={
            "discovery_probe": FieldConfig(oid=".1.3.6.1.2.1.1.3.0"),
        },
    )

    block = TelegrafVscode().generate_telegraf_config(config, nodes=[_node()])[
        "inputs"
    ]["snmp"][0]

    assert block["name_override"] == "discovery_probe"
    assert block["field"] == [
        {"name": "discovery_probe", "oid": ".1.3.6.1.2.1.1.3.0"}
    ]


def test_generate_telegraf_config_uses_node_port():
    block = TelegrafVscode().generate_telegraf_config(
        _config(), nodes=[_node(host="dev.example", port=1161)]
    )["inputs"]["snmp"][0]

    assert block["agents"] == ["udp://dev.example:1161"]


# --------------------------------------------------------------------------
# TelegrafKube.render_config
# --------------------------------------------------------------------------


def test_render_config_is_read_only():
    api = DummyCoreV1Api()
    plugin = TelegrafKube(core_v1_api=api, namespace="test-ns")

    output = asyncio.run(plugin.render_config(_config(), [_node()]))

    assert "udp://10.0.0.1:161" in output
    assert "[[outputs" not in output
    assert api.patch_calls == []
    assert api.create_calls == []


def test_render_config_does_not_provision_missing_configmap():
    api = DummyCoreV1Api(missing=True)
    plugin = TelegrafKube(core_v1_api=api, namespace="test-ns")

    asyncio.run(plugin.render_config(_config(), [_node()]))

    assert api.patch_calls == []
    assert api.create_calls == []


def test_render_config_rejects_unsafe_resource_type():
    api = DummyCoreV1Api()
    plugin = TelegrafKube(core_v1_api=api, namespace="test-ns")

    try:
        asyncio.run(plugin.render_config(_config(resource_type="../../etc/passwd")))
    except ValueError as exc:
        assert "Unsafe resource type name" in str(exc)
    else:
        raise AssertionError("expected ValueError for unsafe resource_type")

    assert api.patch_calls == []


def test_vscode_publishes_validated_fragments_atomically_and_idempotently(tmp_path):
    plugin = TelegrafVscode(config_dir=tmp_path, config_gid=os.getgid())
    plugin.validate_config = AsyncMock(return_value=True)
    existing = tmp_path / "other.conf"
    existing.write_text("[[inputs.cpu]]\n")
    candidate = asyncio.run(plugin.render_config(_config(), [_node()]))

    assert "[agent]" not in candidate
    assert "[[outputs" not in candidate
    assert asyncio.run(plugin.check_changed(candidate, "first"))
    assert asyncio.run(plugin.publish_config(candidate, "first"))
    assert (tmp_path / "first.conf").read_text() == candidate
    assert (tmp_path / "first.conf").stat().st_mode & 0o777 == 0o640
    assert plugin.validate_config.call_args.args[0] == candidate + "\n" + existing.read_text()
    assert not asyncio.run(plugin.check_changed(candidate, "first"))
    assert not asyncio.run(plugin.publish_config(candidate, "first"))
    assert sorted(p.name for p in tmp_path.iterdir()) == ["first.conf", "other.conf"]


def test_vscode_validation_failure_preserves_existing_fragment(tmp_path):
    plugin = TelegrafVscode(config_dir=tmp_path, config_gid=os.getgid())
    plugin.validate_config = AsyncMock(return_value=False)
    target = tmp_path / "first.conf"
    target.write_text("existing")

    with pytest.raises(TelegrafError, match="validation failed"):
        asyncio.run(plugin.publish_config("new", "first"))

    assert target.read_text() == "existing"


def test_vscode_rejects_unsafe_or_symlink_targets(tmp_path):
    plugin = TelegrafVscode(config_dir=tmp_path, config_gid=os.getgid())
    plugin.validate_config = AsyncMock(return_value=True)
    (tmp_path / "first.conf").symlink_to(tmp_path / "elsewhere")
    with pytest.raises(TelegrafError, match="symlink"):
        asyncio.run(plugin.publish_config("new", "first"))
    with pytest.raises(ValueError, match="Unsafe"):
        asyncio.run(plugin.publish_config("new", "../first"))
    plugin.validate_config.assert_not_awaited()


def test_vscode_rejects_mismatched_fragment_group_before_publication(tmp_path):
    plugin = TelegrafVscode(config_dir=tmp_path, config_gid=os.getgid() + 1)
    plugin.validate_config = AsyncMock(return_value=True)
    target = tmp_path / "first.conf"
    target.write_text("existing")

    with pytest.raises(TelegrafError, match="group does not match"):
        asyncio.run(plugin.publish_config("new", "first"))

    assert target.read_text() == "existing"
    assert sorted(p.name for p in tmp_path.iterdir()) == ["first.conf"]


def test_vscode_republishes_unchanged_fragment_with_incorrect_permissions(tmp_path):
    plugin = TelegrafVscode(config_dir=tmp_path, config_gid=os.getgid())
    plugin.validate_config = AsyncMock(return_value=True)
    target = tmp_path / "first.conf"
    target.write_text("unchanged")
    target.chmod(0o600)

    assert asyncio.run(plugin.publish_config("unchanged", "first"))
    assert target.stat().st_mode & 0o777 == 0o640


def test_vscode_requires_configured_group(tmp_path):
    plugin = TelegrafVscode(config_dir=tmp_path, config_gid=os.getgid())
    plugin.config_gid = None
    plugin.validate_config = AsyncMock(return_value=True)

    with pytest.raises(TelegrafError, match="TELEGRAF_CONFIG_GID"):
        asyncio.run(plugin.publish_config("new", "first"))
    plugin.validate_config.assert_not_awaited()


@pytest.mark.parametrize("setgid", [False, True])
def test_vscode_auto_group_matches_files_created_in_directory(tmp_path, setgid):
    tmp_path.chmod(0o2770 if setgid else 0o770)
    plugin = TelegrafVscode(config_dir=tmp_path, config_gid="auto")
    plugin.validate_config = AsyncMock(return_value=True)

    assert asyncio.run(plugin.publish_config("new", "first"))
    target = tmp_path / "first.conf"
    assert target.stat().st_gid == plugin._config_gid()
    assert target.stat().st_mode & 0o777 == 0o640
    assert not asyncio.run(plugin.check_changed("new", "first"))


@pytest.mark.parametrize("value, expected", [("auto", "auto"), ("42", 42)])
def test_vscode_config_group_setting_accepts_auto_or_numeric(monkeypatch, value, expected):
    from admin_api.settings import Settings

    monkeypatch.setenv("TELEGRAF_CONFIG_GID", value)
    assert Settings().telegraf_config_gid == expected
