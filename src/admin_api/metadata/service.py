import hashlib
import json
import logging
import re

from typing import TYPE_CHECKING

from typing import TYPE_CHECKING

from datetime import date, datetime
from pydantic import BaseModel, model_validator, create_model

logger = logging.getLogger(__name__)

if TYPE_CHECKING:
    from metranova.storage.clickhouse import Clickhouse

if TYPE_CHECKING:
    from metranova.storage.clickhouse import Clickhouse


def slugify(value: str) -> str:
    """Convert a string to a slug format."""
    return value.lower().replace(" ", "_")


CH_TYPE_MAP: dict[str, type] = {
    "String": str,
    "UUID": str,
    "Bool": bool,
    "UInt8": int,
    "UInt16": int,
    "UInt32": int,
    "UInt64": int,
    "Int8": int,
    "Int16": int,
    "Int32": int,
    "Int64": int,
    "Float32": float,
    "Float64": float,
    "Date": date,
    "DateTime": datetime,
    "DateTime64": datetime,
    "Array": list,
    "IPv6": str,
}


def resolve_python_type(ch_type: str) -> type:
    """Strip parameterization (e.g. DateTime64(3, 'UTC')) and resolve."""
    base = re.split(r"[\(\s]", ch_type)[0]
    return CH_TYPE_MAP.get(base, str)  # fall back to str for unknown types


class MetadataField(BaseModel):
    name: str
    type: str
    nullable: bool
    table: str | None = None

    @model_validator(mode="after")
    def validate_reference(self) -> "MetadataField":
        if self.type == "reference" and self.table is None:
            raise ValueError("table is required when type is reference")
        if self.type != "reference" and self.table is not None:
            raise ValueError("table should only be provided when type is reference")
        return self


RESERVED_COLUMNS = {
    "id",
    "ref",
    "hash",
    "created_at",
    "insert_time",
    "updated_at",
    "tag",
    "policy_level",
    "policy_scope",
    "policy_originator",
    "ext",
}


def compute_record_hash(record: dict) -> str:
    payload = {k: v for k, v in record.items() if k not in RESERVED_COLUMNS}
    serialized = json.dumps(payload, sort_keys=True, default=str)
    return hashlib.md5(serialized.encode()).hexdigest()


def build_metadata_id(record: dict[str, any], identifier: list[str]) -> str:
    """Build the metadata record id from configured identifier fields."""
    parts: list[str] = []
    for field in identifier:
        if field not in record:
            raise ValueError(f"Identifier field '{field}' is required.")

        value = record[field]
        if value is None:
            raise ValueError(f"Identifier field '{field}' cannot be null.")

        if isinstance(value, list):
            parts.append("::".join(str(item) for item in value))
        else:
            parts.append(str(value))

    return "::".join(parts)


class MetadataService:
    """Service class for handling metadata operations."""

    def __init__(self, storage: "Clickhouse"):
        self.storage = storage
        self.client = storage.client

    async def create_metadata_type(
        self, name: str, identifier: list[str], fields: list[MetadataField]
    ):
        """Create a new metadata type

        This creates both a new database table and a new an entry in
        metranova.definition.
        """
        slug = slugify(name)
        existing = await self.storage.find_resource_type_by_slug(slug)
        if existing is not None:
            raise ValueError(f"Metadata type with slug '{slug}' already exists.")

        if not fields:
            raise ValueError("Metadata type must include at least one field")

        _primary_keys = [self.storage._quoted_identifier(key) for key in identifier]
        _table = f"meta_{slug}"
        table_exists = await self.storage._table_exists(_table)
        if table_exists:
            raise ValueError(f"Metadata table '{_table}' already exists.")

        if not fields:
            raise ValueError("Metadata type must include at least one field")

        _primary_keys = [self.storage._quoted_identifier(key) for key in identifier]
        order_expr = "id" if not _primary_keys else f"id, {', '.join(_primary_keys)}"
        _cols = []
        for f in fields:
            _name = self.storage._quoted_identifier(f.name)
            _type = self.storage._validated_column_type(f.type)
            if f.nullable:
                _cols.append(f"{_name} {_type}")
            else:
                _cols.append(f"{_name} {_type} NOT NULL")

        on_cluster_clause = await self.storage._get_on_cluster_clause(
            self.storage.metadata_engine
        )

        query = f"""
        CREATE TABLE {self.storage._qualified_table_name(_table)}{on_cluster_clause} (
            id String NOT NULL,
            ref String NOT NULL,
            hash String NOT NULL,
            created_at DateTime DEFAULT now() NOT NULL,
            insert_time DateTime DEFAULT now() NOT NULL,
            updated_at DateTime DEFAULT now() NOT NULL,
            tag Array(LowCardinality(String)), 
            policy_level LowCardinality(String) NOT NULL,
            policy_scope Array(LowCardinality(String)) NOT NULL,
            policy_originator LowCardinality(String) NOT NULL,
            {",\n".join(_cols)},
            ext JSON
        )
        ENGINE = {self.storage._validated_engine_name(self.storage.metadata_engine)}()
        ORDER BY ({order_expr})
        PRIMARY KEY ({order_expr})
        PARTITION BY insert_time;
        """

        try:
            await self.client.command(query)
        except Exception as e:
            logger.exception(f"Failed to create metadata table for type '{slug}': {e}")
            raise Exception(f"Failed to create metadata table for type '{slug}': {e}")
        else:
            logger.warning(
                "Metadata table '%s' already exists without definition; reusing existing table",
                _table,
            )

        try:
            await self.client.insert(
                database=self.storage.database,
                table="definition",
                data=[
                    [
                        f"def_{slug}",
                        f"def_{slug}__v1",
                        name,
                        slug,
                        "metadata",
                        [(f.name, f.type, f.nullable, f.table or "") for f in fields],
                        [],
                        identifier,
                        "",
                    ]
                ],
                column_names=[
                    "id",
                    "ref",
                    "name",
                    "slug",
                    "type",
                    "meta_fields",
                    "data_fields",
                    "identifier",
                    "ttl",
                ],
            )
        except Exception as e:
            logger.exception(f"Error creating metadata type definition '{slug}': {e}")
            raise Exception(f"Error creating metadata type definition '{slug}': {e}")

    async def delete_metadata_type(self, slug: str):
        meta_table = f"meta_{slug}"
        await self.client.command(
            f"DROP TABLE IF EXISTS {self.storage._qualified_table_name(meta_table)}"
        )
        await self.client.command(
            f"DELETE FROM {self.storage._qualified_table_name('definition')} WHERE slug = %s AND type = 'metadata'",
            parameters=[slug],
        )

    async def update_metadata_type(self, slug: str, fields: list[MetadataField]):
        type_def = await self.get_metadata_type(slug)
        if type_def is None:
            raise LookupError(f"Metadata type '{slug}' not found.")

        identifier_set = set(type_def["identifier"])
        protected = RESERVED_COLUMNS | identifier_set

        for f in fields:
            if f.name in RESERVED_COLUMNS:
                raise ValueError(
                    f"Field '{f.name}' is a reserved column and cannot be modified."
                )
            if f.name in identifier_set:
                raise ValueError(
                    f"Field '{f.name}' is an identifier field and cannot be modified."
                )

        existing_fields = {
            f["field_name"]: f
            for f in type_def["meta_fields"]
            if f["field_name"] not in protected
        }
        new_fields = {f.name: f for f in fields}

        to_add = {
            name: f for name, f in new_fields.items() if name not in existing_fields
        }
        to_remove = {name for name in existing_fields if name not in new_fields}

        table = self.storage._qualified_table_name(f"meta_{slug}")

        for name, f in to_add.items():
            col = self.storage._quoted_identifier(f.name)
            typ = self.storage._validated_column_type(f.type)
            null_clause = "" if f.nullable else " NOT NULL"
            await self.client.command(
                f"ALTER TABLE {table} ADD COLUMN {col} {typ}{null_clause}"
            )

        for name in to_remove:
            col = self.storage._quoted_identifier(name)
            await self.client.command(f"ALTER TABLE {table} DROP COLUMN {col}")

        identifier_field_tuples = [
            (f["field_name"], f["field_type"], f["nullable"], f["table"])
            for f in type_def["meta_fields"]
            if f["field_name"] in identifier_set
        ]
        updated_fields = identifier_field_tuples + [
            (f.name, f.type, f.nullable, f.table or "") for f in fields
        ]

        existing_ref = (
            await self.client.query(
                f"SELECT ref FROM {self.storage._qualified_table_name('definition')}"
                + " WHERE slug = {slug:String} AND length(meta_fields) > 0 ORDER BY updated_at DESC LIMIT 1",
                parameters={"slug": slug},
            )
        ).first_row[0]
        next_version = int(existing_ref.split("__v")[-1]) + 1

        await self.client.insert(
            database=self.storage.database,
            table="definition",
            data=[
                [
                    f"def_{slug}",
                    f"def_{slug}__v{next_version}",
                    type_def["name"],
                    slug,
                    "metadata",
                    updated_fields,
                    [],
                    type_def["identifier"],
                    type_def["ttl"],
                ]
            ],
            column_names=[
                "id",
                "ref",
                "name",
                "slug",
                "type",
                "meta_fields",
                "data_fields",
                "identifier",
                "ttl",
            ],
        )

    async def get_metadata_type(self, slug):
        result = await self.client.query(
            f"SELECT name, slug, type, meta_fields, identifier, ttl, updated_at FROM {self.storage._qualified_table_name('definition')}"
            + " WHERE length(meta_fields) > 0 and slug = {slug:String} ORDER BY updated_at DESC LIMIT 1",
            parameters={"slug": slug},
        )
        if result.row_count == 0:
            return None
        return list(result.named_results())[0]

    async def validate_metadata_record(self, definition: str, record: dict[str, any]):
        # definition = await self.get_metadata_type(slug)

        for field in definition["meta_fields"]:
            field_name = field.get("field_name")
            field_type = field.get("field_type")
            nullable = field.get("nullable")

            v = record.get(field_name, None)
            if not nullable and v is None:
                raise ValueError(f"Field '{field_name}' is required.")

            python_type = resolve_python_type(field_type)
            if v is not None and type(v) != python_type:
                raise ValueError(
                    f"Field '{field_name}' is not of type '{python_type.__name__}'."
                )
        return definition

    async def get_metadata_types(self):
        result = await self.client.query(
            f"SELECT name, slug, type, meta_fields, identifier, ttl, updated_at FROM {self.storage._qualified_table_name('definition')} WHERE length(meta_fields) > 0"
        )
        return list(result.named_results())

    async def create_metadata_record(
        self, definition: dict[str, any], record: dict[str, any]
    ):
        table = f"meta_{definition['slug']}"

        record = record.copy()
        record["id"] = build_metadata_id(record, definition["identifier"])

        new_hash = compute_record_hash(record)

        records = await self.get_metadata_record_history(
            definition["slug"], record["id"]
        )
        version = 1
        if len(records) > 0:
            latest = records[0]
            if latest["hash"] == new_hash:
                return {"ref": latest["ref"], "id": record["id"], "unchanged": True}
            version = int(latest["ref"].split("__v")[-1]) + 1

        record["hash"] = new_hash
        record["ext"] = {}
        record["ref"] = f"{record['id']}__v{version}"
        record.pop("insert_time", None)
        record.pop("created_at", None)
        record.pop("updated_at", None)

        time = datetime.now()
        record["created_at"] = time
        record["updated_at"] = time

        await self.client.insert(
            database=self.storage.database,
            table=table,
            column_names=list(record.keys()),
            data=[list(record.values())],
        )
        return {"ref": record["ref"], "id": record["id"], "unchanged": False}

    async def update_metadata_record(
        self, definition: dict[str, any], record: dict[str, any], version: str
    ):
        table = f"meta_{definition['slug']}"

        record = record.copy()
        record["hash"] = compute_record_hash(record)
        record["ext"] = {}
        record["ref"] = f"{record['id']}__v{version}"
        record.pop("insert_time", None)
        record.pop("created_at", None)
        record.pop("updated_at", None)

        existing = await self.client.query(
            f"""
            SELECT * FROM {self.storage._qualified_table_name(table)} WHERE (id, updated_at) IN (
                SELECT id, max(updated_at) FROM {self.storage._qualified_table_name(table)} WHERE ref=%s GROUP BY (id, created_at)
            ) ORDER BY updated_at DESC
            """,
            parameters=[record["ref"]],
        )
        existing_record = next(existing.named_results(), None)
        if existing_record is None:
            raise ValueError(
                f"Record '{record['ref']}' not found in metadata type '{definition['slug']}'."
            )

        record["created_at"] = existing_record["created_at"]
        record["updated_at"] = datetime.now()

        return await self.client.insert(
            database=self.storage.database,
            table=table,
            column_names=list(record.keys()),
            data=[list(record.values())],
        )

    async def get_metadata_record_history(self, slug: str, _id: str) -> list[dict]:
        result = await self.client.query(
            f"""
            SELECT * FROM {self.storage._qualified_table_name("meta_"+slug)} WHERE (id, updated_at) IN (
                SELECT id, max(updated_at) FROM {self.storage._qualified_table_name("meta_"+slug)} WHERE id=%s GROUP BY (id, created_at)
            ) ORDER BY updated_at DESC
            """,
            parameters=[_id],
        )
        return list(result.named_results())

    async def get_metadata_records(self, slug: str) -> list[dict]:
        result = await self.client.query(
            """
            SELECT *
            FROM (
                SELECT
                    t.*,
                    row_number() OVER (
                        PARTITION BY id
                        ORDER BY updated_at DESC, updated_at DESC, created_at DESC
                    ) AS _rn
                FROM {db:Identifier}.{table:Identifier} t
            )
            WHERE _rn = 1
            """,
            parameters={"db": "metranova", "table": f"meta_{slug}"},
        )
        return list(result.named_results())


LINK_OPS = {"eq": "eq", "==": "eq", "in_prefix": "in_prefix", "in": "in_prefix"}
DATA_TABLE_SYSTEM_COLUMNS = {
    "collector_id",
    "policy_level",
    "policy_scope",
    "policy_originator",
    "insert_time",
    "ext",
}
_IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_WRAPPER_RE = re.compile(r"^(Nullable|LowCardinality)\((.*)\)$")
_INT_RE = re.compile(r"^U?Int(8|16|32|64|128|256)$")


def base_ch_type(ch_type: str) -> str:
    """Strip Nullable(...) / LowCardinality(...) wrappers from a ClickHouse type."""
    value = (ch_type or "").strip()
    while True:
        m = _WRAPPER_RE.fullmatch(value)
        if not m:
            return value
        value = m.group(2).strip()


def _is_string_like(base: str) -> bool:
    return base in ("String", "reference") or base.startswith("FixedString(")


def _is_int(base: str) -> bool:
    return bool(_INT_RE.fullmatch(base))


def eq_types_compatible(data_type: str, meta_type: str) -> bool:
    a, b = base_ch_type(data_type), base_ch_type(meta_type)
    if _is_string_like(a) and _is_string_like(b):
        return True
    if _is_int(a) and _is_int(b):
        return True
    return a == b


def _field_tuple(field) -> tuple[str, str]:
    if isinstance(field, dict):
        return field.get("field_name"), field.get("field_type")
    return field[0], field[1]


def _strip_prefix(value: str, prefix: str) -> str:
    value = (value or "").strip()
    return value[len(prefix) :] if value.startswith(prefix) else value


def _link_to_response(link: dict) -> dict:
    out = {k: v for k, v in link.items()}
    if isinstance(out.get("match"), str):
        out["match"] = json.loads(out["match"])
    return out


class MetadataLinkService:
    """Manage links between a metadata type (meta_<slug>) and a data type (data_<slug>)."""

    def __init__(self, storage: "Clickhouse"):
        self.storage = storage
        self.metadata = MetadataService(storage)

    async def _get_meta_type(self, meta_slug: str) -> dict:
        meta_def = await self.metadata.get_metadata_type(meta_slug)
        if meta_def is None or meta_def.get("type") != "metadata":
            raise LookupError(f"Metadata type '{meta_slug}' not found.")
        return meta_def

    async def _get_data_type(self, data_slug: str) -> dict:
        data_def = await self.storage.find_data_type_by_slug(data_slug)
        if data_def is None or not data_def.get("data_fields"):
            raise LookupError(f"Data type '{data_slug}' not found.")
        return data_def

    @staticmethod
    def _validate_name(label: str, value: str) -> None:
        if not isinstance(value, str) or not _IDENTIFIER_RE.fullmatch(value):
            raise ValueError(f"Invalid {label} '{value}'.")
        if value in DATA_TABLE_SYSTEM_COLUMNS:
            raise ValueError(f"{label} '{value}' is a reserved column name.")

    @staticmethod
    def _normalize_match(match, data_types: dict, meta_types: dict) -> list[list[str]]:
        if not match:
            raise ValueError("match must contain at least one clause.")
        clauses = []
        for clause in match:
            if not isinstance(clause, (list, tuple)) or len(clause) != 3:
                raise ValueError(
                    f"Invalid match clause {clause!r}: expected [data_field, op, meta_field]."
                )
            raw_data, raw_op, raw_meta = clause
            op = LINK_OPS.get(str(raw_op).strip())
            if op is None:
                raise ValueError(
                    f"Unsupported match operator '{raw_op}'. Use '==' (eq) or 'in' (in_prefix)."
                )
            data_field = _strip_prefix(str(raw_data), "data.")
            meta_field = _strip_prefix(str(raw_meta), "meta.")
            if data_field not in data_types:
                raise ValueError(f"Data field '{data_field}' not found in data type.")
            if meta_field not in meta_types:
                raise ValueError(f"Meta field '{meta_field}' not found in metadata type.")

            data_base = base_ch_type(data_types[data_field])
            meta_base = base_ch_type(meta_types[meta_field])
            if op == "eq":
                if not eq_types_compatible(data_base, meta_base):
                    raise ValueError(
                        f"Incompatible types for '{data_field}' ({data_types[data_field]}) "
                        f"== '{meta_field}' ({meta_types[meta_field]})."
                    )
            else:
                if data_base not in ("IPv4", "IPv6", "String"):
                    raise ValueError(
                        f"Data field '{data_field}' must be IPv4, IPv6 or String for 'in'."
                    )
                meta_ok = _is_string_like(meta_base) or (
                    meta_base.startswith("Array(")
                    and meta_base.endswith(")")
                    and base_ch_type(meta_base[len("Array(") : -1]) == "String"
                )
                if not meta_ok:
                    raise ValueError(
                        f"Meta field '{meta_field}' must be String or Array(String) for 'in'."
                    )
            clauses.append([data_field, op, meta_field])

        if sum(1 for c in clauses if c[1] == "in_prefix") > 1:
            raise ValueError("At most one 'in' (in_prefix) clause is allowed per link.")
        return clauses

    async def create_link(
        self, meta_slug: str, data_type: str, match, id_name: str, ref_name: str
    ) -> dict:
        meta_def = await self._get_meta_type(meta_slug)
        data_def = await self._get_data_type(data_type)

        self._validate_name("id_name", id_name)
        self._validate_name("ref_name", ref_name)
        if id_name == ref_name:
            raise ValueError("id_name and ref_name must differ.")

        meta_types = {
            name: ftype for name, ftype in map(_field_tuple, meta_def["meta_fields"])
        }
        meta_types["id"] = "String"

        data_fields = list(data_def["data_fields"])
        data_types = {name: ftype for name, ftype in map(_field_tuple, data_fields)}

        clauses = self._normalize_match(match, data_types, meta_types)

        table_columns = await self.storage.get_table_columns(f"data_{data_type}")
        existing_columns = {**table_columns, **data_types}

        other_links = await self.storage.find_metadata_links(data_slug=data_type)
        other_link_columns = {l["ref_name"] for l in other_links} | {
            l["id_name"] for l in other_links if l["id_column_created"]
        }

        if ref_name in other_link_columns or ref_name in {l["id_name"] for l in other_links}:
            raise ValueError(
                f"Column '{ref_name}' is already used by another link on '{data_type}'."
            )
        # An unowned Nullable(String) column is reusable: it is left over from a soft
        # unlink or a partially failed link and has the exact type a link would add.
        if (
            ref_name in existing_columns
            and existing_columns[ref_name].replace(" ", "") != "Nullable(String)"
        ):
            raise ValueError(f"Column '{ref_name}' already exists on data type '{data_type}'.")
        if id_name in other_link_columns:
            raise ValueError(
                f"Column '{id_name}' is already populated by another link on '{data_type}'."
            )

        id_column_created = id_name not in existing_columns
        if not id_column_created:
            column_base = base_ch_type(existing_columns[id_name])
            if not _is_string_like(column_base):
                identifier = list(meta_def.get("identifier") or [])
                if len(identifier) != 1 or base_ch_type(
                    meta_types.get(identifier[0], "")
                ) != column_base:
                    raise ValueError(
                        f"Existing column '{id_name}' ({existing_columns[id_name]}) is not "
                        f"compatible with the id of metadata type '{meta_slug}'."
                    )

        link_columns = [id_name, ref_name] if id_column_created else [ref_name]
        new_table_columns = [c for c in link_columns if c not in table_columns]
        new_definition_fields = [
            (c, "Nullable(String)", True) for c in link_columns if c not in data_types
        ]

        link_id = f"link_{data_type}__{ref_name}"
        link = {
            "id": link_id,
            "ref": f"{link_id}__v1",
            "meta_slug": meta_slug,
            "data_slug": data_type,
            "match": json.dumps(clauses),
            "id_name": id_name,
            "ref_name": ref_name,
            "id_column_created": id_column_created,
        }

        await self.storage.add_data_columns(data_type, new_table_columns)
        try:
            if new_definition_fields:
                await self.storage.write_data_definition_version(
                    data_def, [*data_fields, *new_definition_fields]
                )
            await self.storage.insert_metadata_link(link)
        except Exception:
            # Best-effort rollback of columns added by this call. Even if the
            # definition row was written, the dropped columns are simply unused.
            try:
                await self.storage.drop_data_columns(data_type, new_table_columns)
            except Exception as rollback_error:
                logger.error(
                    "Failed to roll back columns %s on data_%s: %s",
                    new_table_columns,
                    data_type,
                    rollback_error,
                )
            raise
        return _link_to_response(link)

    async def list_links(self, meta_slug: str) -> list[dict]:
        await self._get_meta_type(meta_slug)
        links = await self.storage.find_metadata_links(meta_slug=meta_slug)
        return [_link_to_response(l) for l in links]

    async def delete_link(
        self, meta_slug: str, link_id: str, drop_columns: bool = False
    ) -> dict:
        links = await self.storage.find_metadata_links(
            meta_slug=meta_slug, link_id=link_id
        )
        if not links:
            raise LookupError(f"Link '{link_id}' not found for metadata type '{meta_slug}'.")
        link = links[0]

        # Delete the link row last so a failed DROP/definition rewrite can be retried.
        dropped: list[str] = []
        if drop_columns:
            dropped = [link["ref_name"]]
            if link["id_column_created"]:
                dropped.append(link["id_name"])
            await self.storage.drop_data_columns(link["data_slug"], dropped)
            data_def = await self.storage.find_data_type_by_slug(link["data_slug"])
            if data_def is not None:
                remaining = [
                    f for f in data_def["data_fields"] if _field_tuple(f)[0] not in dropped
                ]
                await self.storage.write_data_definition_version(data_def, remaining)

        await self.storage.delete_metadata_link(link_id)
        return {"id": link_id, "deleted": True, "dropped_columns": dropped}
