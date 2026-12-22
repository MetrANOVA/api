import pytest
from fastapi.testclient import TestClient

from admin_api.app import app


class FakeStorage:
    def close(self):
        pass


class StubLinkService:
    calls: list = []
    error: Exception | None = None

    def __init__(self, storage):
        pass

    async def _maybe_raise(self):
        if StubLinkService.error is not None:
            raise StubLinkService.error

    async def create_link(self, meta_slug, data_type, match, id_name, ref_name):
        StubLinkService.calls.append(("create", meta_slug, data_type, match, id_name, ref_name))
        await self._maybe_raise()
        return {"id": f"link_{data_type}__{ref_name}"}

    async def list_links(self, meta_slug):
        StubLinkService.calls.append(("list", meta_slug))
        await self._maybe_raise()
        return [{"id": "link_flow__iface_ref"}]

    async def delete_link(self, meta_slug, link_id, drop_columns):
        StubLinkService.calls.append(("delete", meta_slug, link_id, drop_columns))
        await self._maybe_raise()
        return {"id": link_id, "deleted": True, "dropped_columns": []}


@pytest.fixture
def client(monkeypatch):
    async def fake_create(cls):
        return FakeStorage()

    monkeypatch.setattr("admin_api.context.Clickhouse.create", classmethod(fake_create))
    monkeypatch.setattr("admin_api.metadata.router.MetadataLinkService", StubLinkService)
    StubLinkService.calls = []
    StubLinkService.error = None
    with TestClient(app) as c:
        yield c


def test_create_link_route(client):
    body = {
        "data_type": "flow",
        "match": [["data.router", "==", "meta.device"]],
        "id_name": "iface_id",
        "ref_name": "iface_ref",
    }
    response = client.post("/metadata/interface/links", json=body)

    assert response.status_code == 200
    assert response.json() == {"id": "link_flow__iface_ref"}
    assert StubLinkService.calls == [
        ("create", "interface", "flow", [["data.router", "==", "meta.device"]], "iface_id", "iface_ref")
    ]


def test_list_links_route_is_not_captured_by_record_history(client):
    response = client.get("/metadata/interface/links")

    assert response.status_code == 200
    assert StubLinkService.calls == [("list", "interface")]


@pytest.mark.parametrize("query,expected", [("", False), ("?drop_columns=true", True)])
def test_delete_link_route_drop_columns(client, query, expected):
    response = client.delete(f"/metadata/interface/links/link_flow__iface_ref{query}")

    assert response.status_code == 200
    assert StubLinkService.calls == [("delete", "interface", "link_flow__iface_ref", expected)]


@pytest.mark.parametrize(
    "error,status", [(ValueError("bad"), 400), (LookupError("missing"), 404)]
)
def test_link_routes_map_errors(client, error, status):
    StubLinkService.error = error
    body = {"data_type": "flow", "match": [["a", "==", "b"]], "id_name": "x", "ref_name": "y"}

    assert client.post("/metadata/interface/links", json=body).status_code == status
    assert client.delete("/metadata/interface/links/l").status_code == status
