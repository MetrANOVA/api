import asyncio
import json
import re
from types import SimpleNamespace

import pytest

from admin_api.metadata.service import MetadataField, MetadataService


class DummyClient:
    def __init__(self):
        self.command_calls = []
        self.insert_calls = []

    async def command(self, query):
        self.command_calls.append(query)

    async def insert(self, **kwargs):
        self.insert_calls.append(kwargs)


class DummyStorage:
    def __init__(self, table_exists: bool):
        self.database = "metranova"
        self.metadata_engine = "MergeTree"
        self.client = DummyClient()
        self._table_exists_value = table_exists

    async def find_resource_type_by_slug(self, slug: str):
        return None

    def _quoted_identifier(self, name: str) -> str:
        return f"`{name}`"

    def _validated_column_type(self, field_type: str) -> str:
        return field_type

    def _validated_engine_name(self, engine: str) -> str:
        return engine

    def _qualified_table_name(self, table_name: str) -> str:
        return f"`{self.database}`.`{table_name}`"

    async def _table_exists(self, table_name: str) -> bool:
        return self._table_exists_value

    async def _get_on_cluster_clause(self, engine_name: str | None = None) -> str:
        return ""


class ClusteredDummyStorage(DummyStorage):
    async def _get_on_cluster_clause(self, engine_name: str | None = None) -> str:
        return " ON CLUSTER 'cluster-a'"


class QueryingDummyClient(DummyClient):
    def __init__(self, query_result=None):
        super().__init__()
        self.query_calls = []
        self.query_result = query_result or []

    async def query(self, query, parameters=None):
        self.query_calls.append((query, parameters))
        rows = self.query_result
        return SimpleNamespace(
            row_count=len(rows),
            named_results=lambda: iter(rows),
        )


def test_create_metadata_type_fails_when_table_already_exists():
    storage = DummyStorage(table_exists=True)
    service = MetadataService(storage)

    with pytest.raises(ValueError) as exc_info:
        asyncio.run(
            service.create_metadata_type(
                name="POP",
                identifier=["pop_id"],
                fields=[
                    MetadataField(name="pop_id", type="String", nullable=False),
                ],
            )
        )

    assert storage.client.command_calls == []
    assert len(storage.client.insert_calls) == 0
    assert "already exists" in str(exc_info.value)


def test_create_metadata_type_keeps_identifier_empty_when_omitted():
    storage = DummyStorage(table_exists=False)
    service = MetadataService(storage)

    asyncio.run(
        service.create_metadata_type(
            name="POP",
            identifier=[],
            fields=[
                MetadataField(name="pop_id", type="String", nullable=False),
                MetadataField(name="name", type="String", nullable=False),
            ],
        )
    )

    insert_call = storage.client.insert_calls[0]
    assert insert_call["data"][0][7] == []


def test_create_metadata_type_uses_id_only_keys_when_identifier_omitted():
    storage = DummyStorage(table_exists=False)
    service = MetadataService(storage)

    asyncio.run(
        service.create_metadata_type(
            name="POP",
            identifier=[],
            fields=[
                MetadataField(name="pop_id", type="String", nullable=False),
            ],
        )
    )

    assert len(storage.client.command_calls) == 1
    query = storage.client.command_calls[0]
    assert "ORDER BY (id)" in query
    assert "PRIMARY KEY (id)" in query


def test_create_metadata_type_uses_on_cluster_clause_when_available():
    storage = ClusteredDummyStorage(table_exists=False)
    service = MetadataService(storage)

    asyncio.run(
        service.create_metadata_type(
            name="POP",
            identifier=["pop_id"],
            fields=[
                MetadataField(name="pop_id", type="String", nullable=False),
            ],
        )
    )

    query = storage.client.command_calls[0]
    assert "ON CLUSTER 'cluster-a'" in query
    assert "CREATE TABLE `metranova`.`meta_pop` ON CLUSTER 'cluster-a'" in query


def test_create_metadata_type_rejects_empty_fields():
    storage = DummyStorage(table_exists=False)
    service = MetadataService(storage)

    with pytest.raises(ValueError) as exc_info:
        asyncio.run(
            service.create_metadata_type(
                name="POP",
                identifier=[],
                fields=[],
            )
        )

    assert "at least one field" in str(exc_info.value).lower()


# def test_get_metadata_records_uses_created_at_for_latest_version_lookup():
#     storage = DummyStorage(table_exists=False)
#     storage.client = QueryingDummyClient()
#     service = MetadataService(storage)

#     asyncio.run(service.get_metadata_records("interface-traffic"))

#     query, parameters = storage.client.query_calls[0]
#     assert "max(created_at) AS max_created_at" in query
#     assert "t.created_at = latest.max_created_at" in query
#     assert parameters == {"db": "metranova", "table": "meta_interface-traffic"}


def test_create_metadata_record_does_not_explicitly_insert_insert_time():
    storage = DummyStorage(table_exists=False)
    storage.client = QueryingDummyClient()
    service = MetadataService(storage)

    result = asyncio.run(
        service.create_metadata_record(
            {"slug": "interface-traffic", "identifier": ["node", "intf"]},
            {
                "node": "router-1",
                "intf": "xe-0/0/0",
                "insert_time": "should-be-ignored",
            },
        )
    )

    insert_call = storage.client.insert_calls[0]
    assert result["unchanged"] is False
    assert "insert_time" not in insert_call["column_names"]
    assert "created_at" in insert_call["column_names"]
    assert "updated_at" in insert_call["column_names"]


def test_create_metadata_record_uses_scalar_identifier_field_for_id():
    storage = DummyStorage(table_exists=False)
    storage.client = QueryingDummyClient()
    service = MetadataService(storage)

    result = asyncio.run(
        service.create_metadata_record(
            {"slug": "pop", "identifier": ["pop_id"]},
            {
                "id": "341",
                "pop_id": 341,
                "name": "BB: Indianapolis - IU (roadm)",
                "locality": "ICTC",
                "type": "BB",
            },
        )
    )

    assert result["id"] == "341"

    insert_call = storage.client.insert_calls[0]
    id_index = insert_call["column_names"].index("id")
    assert insert_call["data"][0][id_index] == "341"


# --- Metadata links ---

from admin_api.metadata.service import MetadataLinkService  # noqa: E402


META_IFACE = {
    "name": "Interface",
    "slug": "interface",
    "type": "metadata",
    "meta_fields": [
        {"field_name": "device", "field_type": "LowCardinality(String)", "nullable": False, "table": ""},
        {"field_name": "ifindex", "field_type": "UInt32", "nullable": False, "table": ""},
        {"field_name": "prefixes", "field_type": "Array(String)", "nullable": True, "table": ""},
        {"field_name": "speed", "field_type": "Float64", "nullable": True, "table": ""},
    ],
    "identifier": ["device", "ifindex"],
    "ttl": "",
}

DATA_FLOW = {
    "id": "def_flow",
    "ref": "def_flow__v3",
    "name": "Flow",
    "slug": "flow",
    "type": "data",
    "meta_fields": [],
    "data_fields": [
        {"field_name": "router", "field_type": "String", "nullable": False},
        {"field_name": "in_if", "field_type": "Nullable(UInt16)", "nullable": True},
        {"field_name": "src_ip", "field_type": "IPv6", "nullable": False},
        {"field_name": "src_as_id", "field_type": "UInt32", "nullable": True},
        {"field_name": "bytes", "field_type": "Float64", "nullable": False},
    ],
    "identifier": [],
    "ttl": "30 DAY",
    "engine_type": "CoalescingMergeTree",
    "is_replicated": False,
}


class LinkStorage:
    def __init__(self, meta=None, data=None, links=None):
        self.database = "metranova"
        self.events = []
        self.links = list(links or [])
        self.data = data if data is not None else DATA_FLOW
        meta_rows = [meta if meta is not None else META_IFACE]
        self.client = QueryingDummyClient(query_result=[r for r in meta_rows if r])

    def _qualified_table_name(self, table_name: str) -> str:
        return f"`{self.database}`.`{table_name}`"

    async def find_data_type_by_slug(self, slug):
        return self.data if self.data and slug == self.data["slug"] else None

    async def get_table_columns(self, table_name):
        cols = {"collector_id": "LowCardinality(String)", "insert_time": "DateTime"}
        cols.update({f["field_name"]: f["field_type"] for f in self.data["data_fields"]})
        return cols

    async def find_metadata_links(self, meta_slug=None, data_slug=None, link_id=None):
        return [
            l
            for l in self.links
            if (meta_slug is None or l["meta_slug"] == meta_slug)
            and (data_slug is None or l["data_slug"] == data_slug)
            and (link_id is None or l["id"] == link_id)
        ]

    async def add_data_columns(self, slug, column_names):
        self.events.append(("add_columns", slug, list(column_names)))

    async def drop_data_columns(self, slug, column_names):
        self.events.append(("drop_columns", slug, list(column_names)))

    async def write_data_definition_version(self, current, data_fields):
        names = [f["field_name"] if isinstance(f, dict) else f[0] for f in data_fields]
        self.events.append(("definition", current["ref"], names, list(data_fields)))
        return "def_flow__v4"

    async def insert_metadata_link(self, link):
        self.events.append(("insert_link", link))
        self.links.append(link)

    async def delete_metadata_link(self, link_id):
        self.events.append(("delete_link", link_id))
        self.links = [l for l in self.links if l["id"] != link_id]


def _create(storage, match, id_name="iface_id", ref_name="iface_ref", data_type="flow"):
    return asyncio.run(
        MetadataLinkService(storage).create_link(
            "interface", data_type, match, id_name, ref_name
        )
    )


def test_create_link_ddl_order_and_normalized_match():
    storage = LinkStorage()

    link = _create(
        storage,
        [["data.router", "==", "meta.device"], ["in_if", "eq", "ifindex"]],
    )

    assert [e[0] for e in storage.events] == ["add_columns", "definition", "insert_link"]
    assert storage.events[0] == ("add_columns", "flow", ["iface_id", "iface_ref"])
    definition = storage.events[1]
    assert definition[1] == "def_flow__v3"
    assert definition[2][-2:] == ["iface_id", "iface_ref"]
    assert definition[3][-1] == ("iface_ref", "Nullable(String)", True)
    stored = storage.events[2][1]
    assert stored["id"] == "link_flow__iface_ref"
    assert stored["ref"] == "link_flow__iface_ref__v1"
    assert json.loads(stored["match"]) == [
        ["router", "eq", "device"],
        ["in_if", "eq", "ifindex"],
    ]
    assert stored["id_column_created"] is True
    assert link["match"] == [["router", "eq", "device"], ["in_if", "eq", "ifindex"]]


def test_create_two_links_same_meta_and_data_type():
    storage = LinkStorage()

    _create(storage, [["router", "==", "device"]], "src_iface_id", "src_iface_ref")
    _create(storage, [["src_ip", "in", "prefixes"]], "dst_iface_id", "dst_iface_ref")

    assert [l["id"] for l in storage.links] == [
        "link_flow__src_iface_ref",
        "link_flow__dst_iface_ref",
    ]
    assert json.loads(storage.links[1]["match"]) == [["src_ip", "in_prefix", "prefixes"]]


def test_create_link_existing_id_column_is_not_created():
    storage = LinkStorage(
        meta={**META_IFACE, "identifier": ["ifindex"]},
    )

    link = _create(storage, [["router", "==", "device"]], "src_as_id", "as_ref")

    assert link["id_column_created"] is False
    assert storage.events[0] == ("add_columns", "flow", ["as_ref"])
    assert storage.events[1][2][-1] == "as_ref"
    assert "src_as_id" in storage.events[1][2]


@pytest.mark.parametrize(
    "kwargs,error",
    [
        ({"match": []}, "at least one clause"),
        ({"match": [["router", "!=", "device"]]}, "Unsupported match operator"),
        ({"match": [["nope", "==", "device"]]}, "Data field 'nope'"),
        ({"match": [["router", "==", "nope"]]}, "Meta field 'nope'"),
        ({"match": [["bytes", "==", "device"]]}, "Incompatible types"),
        ({"match": [["router", "==", "speed"]]}, "Incompatible types"),
        ({"match": [["bytes", "in", "prefixes"]]}, "must be IPv4, IPv6 or String"),
        ({"match": [["src_ip", "in", "ifindex"]]}, "String or Array(String)"),
        (
            {"match": [["src_ip", "in", "prefixes"], ["router", "in", "device"]]},
            "At most one",
        ),
        ({"match": [["router", "==", "device"]], "ref_name": "bytes"}, "already exists"),
        ({"match": [["router", "==", "device"]], "ref_name": "bad-name"}, "Invalid ref_name"),
        ({"match": [["router", "==", "device"]], "id_name": "collector_id"}, "reserved"),
        ({"match": [["router", "==", "device"]], "id_name": "iface_ref"}, "must differ"),
        # src_as_id is UInt32 but the meta identifier has two fields.
        ({"match": [["router", "==", "device"]], "id_name": "src_as_id"}, "not compatible"),
    ],
)
def test_create_link_validation_errors(kwargs, error):
    storage = LinkStorage()

    with pytest.raises(ValueError, match=re.escape(error)):
        _create(storage, **kwargs)

    assert storage.events == []


def test_create_link_compatible_eq_types():
    # Nullable(UInt16) vs UInt32 (any int), String vs LowCardinality(String), meta.id.
    storage = LinkStorage()
    _create(storage, [["in_if", "==", "ifindex"], ["router", "==", "meta.id"]])
    assert storage.events[-1][0] == "insert_link"


def test_create_link_rejects_columns_used_by_other_links():
    storage = LinkStorage()
    _create(storage, [["router", "==", "device"]], "a_id", "a_ref")
    # The fake table does not gain the new columns, so only the other-link check applies.
    with pytest.raises(ValueError, match="another link"):
        _create(storage, [["router", "==", "device"]], "b_id", "a_id")
    with pytest.raises(ValueError, match="another link"):
        _create(storage, [["router", "==", "device"]], "a_ref", "b_ref")


def test_create_link_missing_types_raise_lookup_error():
    with pytest.raises(LookupError, match="Metadata type"):
        _create(LinkStorage(meta={}), [["router", "==", "device"]])
    with pytest.raises(LookupError, match="Metadata type"):
        _create(LinkStorage(meta={**META_IFACE, "type": "data"}), [["router", "==", "device"]])
    with pytest.raises(LookupError, match="Data type"):
        _create(LinkStorage(), [["router", "==", "device"]], data_type="missing")


def _existing_link(id_column_created=True):
    return {
        "id": "link_flow__iface_ref",
        "ref": "link_flow__iface_ref__v1",
        "meta_slug": "interface",
        "data_slug": "flow",
        "match": '[["router", "eq", "device"]]',
        "id_name": "iface_id",
        "ref_name": "iface_ref",
        "id_column_created": id_column_created,
    }


def _flow_with_link_columns():
    return {
        **DATA_FLOW,
        "data_fields": [
            *DATA_FLOW["data_fields"],
            {"field_name": "iface_id", "field_type": "Nullable(String)", "nullable": True},
            {"field_name": "iface_ref", "field_type": "Nullable(String)", "nullable": True},
        ],
    }


def test_delete_link_without_drop_columns_only_deletes_row():
    storage = LinkStorage(data=_flow_with_link_columns(), links=[_existing_link()])

    result = asyncio.run(
        MetadataLinkService(storage).delete_link("interface", "link_flow__iface_ref", False)
    )

    assert storage.events == [("delete_link", "link_flow__iface_ref")]
    assert result == {"id": "link_flow__iface_ref", "deleted": True, "dropped_columns": []}


@pytest.mark.parametrize(
    "id_column_created,dropped",
    [(True, ["iface_ref", "iface_id"]), (False, ["iface_ref"])],
)
def test_delete_link_with_drop_columns(id_column_created, dropped):
    storage = LinkStorage(
        data=_flow_with_link_columns(), links=[_existing_link(id_column_created)]
    )

    asyncio.run(
        MetadataLinkService(storage).delete_link("interface", "link_flow__iface_ref", True)
    )

    assert [e[0] for e in storage.events] == ["drop_columns", "definition", "delete_link"]
    assert storage.events[0] == ("drop_columns", "flow", dropped)
    remaining = storage.events[1][2]
    assert not set(dropped) & set(remaining)
    assert "router" in remaining


def test_delete_link_keeps_link_row_when_drop_fails():
    storage = LinkStorage(data=_flow_with_link_columns(), links=[_existing_link()])

    async def failing_drop(slug, column_names):
        raise RuntimeError("ON CLUSTER timeout")

    storage.drop_data_columns = failing_drop
    with pytest.raises(RuntimeError):
        asyncio.run(
            MetadataLinkService(storage).delete_link("interface", "link_flow__iface_ref", True)
        )
    assert [l["id"] for l in storage.links] == ["link_flow__iface_ref"]


def test_create_link_rolls_back_added_columns_on_failure():
    storage = LinkStorage()

    async def failing_insert(link):
        raise RuntimeError("insert failed")

    storage.insert_metadata_link = failing_insert
    with pytest.raises(RuntimeError):
        _create(storage, [["router", "==", "device"]])
    assert storage.events[0] == ("add_columns", "flow", ["iface_id", "iface_ref"])
    assert storage.events[-1] == ("drop_columns", "flow", ["iface_id", "iface_ref"])


def test_create_link_reuses_unowned_nullable_string_ref_column():
    # e.g. left behind by a soft unlink (drop_columns=false)
    storage = LinkStorage(data=_flow_with_link_columns())

    link = _create(storage, [["router", "==", "device"]], "router", "iface_ref")

    assert link["id_column_created"] is False
    assert [e[0] for e in storage.events] == ["add_columns", "insert_link"]
    assert storage.events[0] == ("add_columns", "flow", [])


def test_delete_link_unknown_raises_lookup_error():
    storage = LinkStorage(links=[_existing_link()])
    with pytest.raises(LookupError):
        asyncio.run(MetadataLinkService(storage).delete_link("other", "link_flow__iface_ref"))
    assert storage.events == []


def test_list_links_parses_match():
    storage = LinkStorage(links=[_existing_link()])
    links = asyncio.run(MetadataLinkService(storage).list_links("interface"))
    assert links[0]["match"] == [["router", "eq", "device"]]
