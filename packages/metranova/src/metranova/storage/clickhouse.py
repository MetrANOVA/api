import clickhouse_connect
import inspect
import logging
import os
import re

from .base import StorageEngine, CollectionField, CollectionType
from ..container.kube import restart_deployment
from admin_api.metadata.service import MetadataField
from clickhouse_connect.driver.query import QueryResult

logger = logging.getLogger(__name__)


class Clickhouse(StorageEngine):
    _IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
    _TYPE_PATTERN = re.compile(r"^[A-Za-z0-9_,()\s]+$")

    def __init__(self):
        super().__init__()

        self.metadata_engine = "MergeTree"
        self.data_engine = "CoalescingMergeTree"

        # ClickHouse configuration from environment
        self.host = os.getenv("CLICKHOUSE_HOST", "localhost")
        # self.port = int(os.getenv("CLICKHOUSE_PORT", "8123"))
        port = os.getenv("CLICKHOUSE_PORT", "8123")
        try:
            self.port = int(port)
        except ValueError:
            logger.warning(
                f"Invalid CLICKHOUSE_PORT value '{port}', defaulting to 8123"
            )
            self.port = 8123
        self.database = os.getenv("CLICKHOUSE_DB", "default")
        self.username = os.getenv("CLICKHOUSE_USERNAME", "default")
        self.password = os.getenv("CLICKHOUSE_PASSWORD", "")
        self.cluster_name = os.getenv("CLICKHOUSE_CLUSTER_NAME", None)
        self._cluster_info_cache: dict | None = None

        self.container_manager = os.getenv("CONTAINER_MANAGER", "docker")
        pipeline_deployments = os.getenv("PIPELINE_DEPLOYMENTS", "")
        self.pipelines = [p.strip() for p in pipeline_deployments.split(",") if p.strip()]

        # self.is_connected = False
        self.client = None

    @classmethod
    async def create(cls) -> "Clickhouse":
        instance = cls()

        await instance.connect(database="default")
        if os.getenv("CLICKHOUSE_SKIP_DB_CREATE", "false").lower() != "true":
            await instance.create_database()

        await instance._ensure_definition_table()
        await instance.ensure_transformer_table()
        await instance.ensure_transformer_column_table()
        await instance.ensure_metadata_link_table()
        return instance

    async def connect(self, database: str | None = None):
        if database is None:
            database = self.database
        # Check to see if we need to care about TLS verification
        secure = os.getenv("CLICKHOUSE_SECURE", "false").lower() == "true"
        verify_env = os.getenv("CLICKHOUSE_VERIFY")
        verify = secure if verify_env is None else verify_env.lower() == "true"
        # Initialize ClickHouse connection
        try:
            self.client = await clickhouse_connect.create_async_client(
                host=self.host,
                port=self.port,
                database=database,
                username=self.username,
                password=self.password,
                secure=secure,
                verify=verify,
            )
            # Test connection
            await self.client.ping()
            logger.info(
                f"Connected to ClickHouse at {self.host}:{self.port}, database: {database}"
            )

            cluster_info = await self.get_cluster_info(force_refresh=True)
            if cluster_info.get("mode") == "clustered":
                logger.info(
                    "ClickHouse cluster configuration detected. Using cluster-aware database engines."
                )
                self.metadata_engine = "ReplicatedMergeTree"
                self.data_engine = "ReplicatedCoalescingMergeTree"
            else:
                self.metadata_engine = "MergeTree"
                self.data_engine = "CoalescingMergeTree"
        except Exception as e:
            logger.error(f"Failed to connect to ClickHouse: {e}")
            raise

    async def create_database(self):
        """Create the target database if it doesn't exist"""
        if not await self.is_connected():
            logger.error("Not connected to database")
            await self.connect()

        if self.database is None:
            logger.warning("No database name specified, skipping database creation")
            return
        try:
            on_cluster_clause = await self._get_on_cluster_clause(self.data_engine)
            create_db_query = (
                f"CREATE DATABASE IF NOT EXISTS {self.database}{on_cluster_clause}"
            )
            logger.debug(f"Creating database with query: {create_db_query}")
            await self.client.command(create_db_query)
            logger.info(f"Database {self.database} is ready")
            # client.close()
        except Exception as e:
            logger.error(f"Failed to create database {self.database}: {e}")
            raise

    async def close(self):
        if self.client is not None:
            close_result = self.client.close()
            if inspect.isawaitable(close_result):
                await close_result
            logger.info("Connection to Clickhouse closed")

    async def is_connected(self):
        if self.client and await self.client.ping():
            return True
        else:
            return False

    def _qualified_table_name(self, table_name: str) -> str:
        return f"`{self.database}`.`{table_name}`"

    def _quoted_identifier(self, name: str) -> str:
        if not self._IDENTIFIER_PATTERN.fullmatch(name):
            raise ValueError(f"Invalid identifier: {name}")
        return f"`{name}`"

    def _validated_engine_name(self, engine: str) -> str:
        if not self._IDENTIFIER_PATTERN.fullmatch(engine):
            raise ValueError(f"Invalid engine name: {engine}")
        return engine

    def _validated_column_type(self, field_type: str) -> str:
        value = field_type.strip()
        if not value:
            raise ValueError("Column type cannot be empty")
        if any(token in value for token in (";", "--", "/*", "*/", "\\")):
            raise ValueError(f"Invalid column type: {field_type}")
        if not self._TYPE_PATTERN.fullmatch(value):
            raise ValueError(f"Invalid column type: {field_type}")
        if value.count("(") != value.count(")"):
            raise ValueError(f"Invalid column type: {field_type}")
        return value

    def _canonicalize_column_type(self, field_type: str, valid_types: list[str]) -> str:
        value = self._validated_column_type(field_type)
        valid_lookup = {valid_type.lower(): valid_type for valid_type in valid_types}
        type_token_pattern = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")

        def replace_token(match: re.Match[str]) -> str:
            token = match.group(0)
            canonical = valid_lookup.get(token.lower())
            if canonical is None:
                raise RuntimeError(
                    f"{field_type} is not a valid ClickHouse column type"
                )
            return canonical

        return type_token_pattern.sub(replace_token, value)

    def _is_replicated_engine(self, engine_name: str) -> bool:
        return engine_name.lower().startswith("replicated")

    @staticmethod
    def _exists_result_to_bool(result) -> bool:
        rows = getattr(result, "result_rows", None) or []
        if not rows:
            return False

        first_row = rows[0]
        first_value = first_row
        if isinstance(first_row, dict):
            first_value = next(iter(first_row.values()), 0)
        elif isinstance(first_row, (list, tuple)) and first_row:
            first_value = first_row[0]

        if isinstance(first_value, bool):
            return first_value

        try:
            return int(first_value) == 1
        except TypeError, ValueError:
            return True

    async def _table_exists(self, table_name: str) -> bool:
        qualified_name = self._qualified_table_name(table_name)
        result = await self.client.query(f"EXISTS TABLE {qualified_name}")
        return self._exists_result_to_bool(result)

    @staticmethod
    def _render_ttl_interval(ttl: str) -> str:
        ttl_expr = ttl.strip()
        if ttl_expr.upper().startswith("INTERVAL "):
            return ttl_expr
        return f"INTERVAL {ttl_expr}"

    async def create_resource_type(
        self,
        name: str,
        slug: str | None = None,
        data_fields: list[CollectionField] | None = None,
        meta_fields: list[MetadataField] | None = None,
        identifier: list[str] | None = None,
        ttl: str = "",
        engine_type: str = "CoalescingMergeTree",
    ) -> tuple[bool, str]:
        if not await self.is_connected():
            return False, "couldn't connect to Clickhouse"

        data_fields = data_fields or []
        meta_fields = meta_fields or []
        identifier = identifier or []

        if not slug:
            slug = name.lower().replace(" ", "_")

        existing = await self.find_resource_type_by_slug(slug)
        if existing:
            logger.warning(f"Resource type with slug '{slug}' already exists")
            return False, f"Resource type with slug '{slug}' already exists"

        definition_id = f"def_{slug}"

        # Validate and canonicalize data field types against live CH types
        ch_types = await self._get_ch_types()
        for f in data_fields:
            f.field_type = self._canonicalize_column_type(f.field_type, ch_types)

        # Validate meta field types — "reference" is a logical type, accepted as-is.
        # Track original table values before normalization for definition storage.
        original_tables = {f.name: f.table for f in meta_fields}
        normalized_meta = []
        for f in meta_fields:
            if f.type.lower() != "reference":
                normalized_type = self._canonicalize_column_type(f.type, ch_types)
                normalized_meta.append(
                    MetadataField(
                        name=f.name,
                        type=normalized_type,
                        nullable=f.nullable,
                        table=f.table,
                    )
                )
            else:
                normalized_meta.append(
                    MetadataField(
                        name=f.name, type="String", nullable=f.nullable, table=None
                    )
                )

        # Verify all identifier fields are present in meta fields
        # meta_field_names = {f.name for f in normalized_meta}
        # missing = [key for key in identifier if key not in meta_field_names]
        # if missing:
        #     logger.error(f"Identifier fields missing from meta fields: {missing}")
        #     return False, f"identifier fields not found in meta fields: {missing}"

        data_fields_tuple = [
            (f.field_name, f.field_type, f.nullable) for f in data_fields
        ]
        # Store normalized type but preserve original table reference in the definition.
        meta_fields_tuple = [
            (f.name, f.type, f.nullable, original_tables.get(f.name) or "")
            for f in normalized_meta
        ]
        meta_fields = normalized_meta

        cluster_info = await self.get_cluster_info()
        is_replicated = cluster_info["mode"] == "clustered"

        # Create both tables BEFORE writing definition rows.
        # ClickHouse DDL cannot be rolled back — tables first so that a failed
        # definition insert leaves orphaned tables (recoverable) rather than
        # definition rows pointing at non-existent tables (not recoverable).
        data_table_name = f"data_{slug}"
        data_table_exists = await self._table_exists(data_table_name)
        if data_table_exists:
            logger.warning(
                "Data table '%s' already exists without definition; reusing existing table",
                data_table_name,
            )
        else:
            try:
                await self.create_data_table(slug, identifier, ttl, data_fields_tuple)
            except Exception as e:
                logger.exception(f"Error creating data table for '{slug}': {e}")
                return False, "Error during data table creation"

        if len(meta_fields) > 0:
            meta_table_name = f"meta_{slug}"
            meta_table_exists = await self._table_exists(meta_table_name)
            if meta_table_exists:
                logger.warning(
                    "Meta table '%s' already exists without definition; reusing existing table",
                    meta_table_name,
                )
            else:
                try:
                    # Reference-type fields are logical; skip them in the physical DDL
                    physical_meta_fields = [
                        MetadataField(name=f.name, type=f.type, nullable=f.nullable)
                        for f in meta_fields
                        if f.type.lower() != "reference"
                    ]
                    await self.create_meta_table(slug, physical_meta_fields, identifier)
                except Exception as e:
                    logger.exception(f"Error creating meta table for '{slug}': {e}")
                    return False, "Error during meta table creation"

        column_names = [
            "id",
            "ref",
            "name",
            "slug",
            "type",
            "meta_fields",
            "data_fields",
            "identifier",
            "ttl",
            "engine_type",
            "is_replicated",
        ]

        data_row = [
            definition_id,
            f"{definition_id}__v1",
            name,
            slug,
            "data",
            meta_fields_tuple,
            data_fields_tuple,
            identifier,
            ttl,
            engine_type,
            is_replicated,
        ]
        try:
            await self.client.insert(
                database=self.database,
                table="definition",
                data=[data_row],
                column_names=column_names,
            )
        except Exception as e:
            logger.exception(
                f"Error during type definition insertion for '{slug}': {e}"
            )
            return False, "Error during type definition insertion"

        return True, f"Type {name} has been successfully created"

    async def find_all_resource_types(self):
        if not await self.is_connected():
            return None

        try:
            result = await self.client.query(f"""
                SELECT
                    id,
                    ref,
                    name,
                    slug,
                    meta_fields,
                    data_fields,
                    identifier,
                    ttl,
                    engine_type,
                    is_replicated,
                    updated_at
                FROM {self.database}.definition
                """)
            column_names = [
                "id",
                "ref",
                "name",
                "slug",
                "meta_fields",
                "data_fields",
                "identifier",
                "ttl",
                "engine_type",
                "is_replicated",
                "updated_at",
            ]
            return [dict(zip(column_names, row)) for row in result.result_rows]
        except Exception as e:
            logger.exception(f"Error retrieving all resource types: {e}")
            return None

    async def find_resource_type_by_slug(self, slug: str):
        """Find a resource type by slug. Returns the row if found, None otherwise."""
        if not await self.is_connected():
            return None
        try:
            result = await self.client.query(
                f"SELECT * FROM {self.database}.definition WHERE slug = %s "
                "ORDER BY updated_at DESC, toUInt64OrZero(splitByString('__v', ref)[-1]) DESC LIMIT 1",
                parameters=[slug],
            )
            if hasattr(result, "named_results"):
                named_rows = list(result.named_results())
                if named_rows:
                    return named_rows[0]

            rows = getattr(result, "result_rows", None)
            if rows and len(rows) > 0:
                return rows[0]

            return None
        except Exception as e:
            logger.error(f"Error checking for existing slug '{slug}': {e}")
            return None

    def _definition_to_dict(self, definition):
        if isinstance(definition, dict):
            return definition

        keys = [
            "id",
            "ref",
            "name",
            "slug",
            "meta_fields",
            "data_fields",
            "identifier",
            "ttl",
            "engine_type",
            "is_replicated",
            "updated_at",
        ]
        return dict(zip(keys, definition))

    def _bump_ref_version(self, ref: str, definition_id: str) -> str:
        match = re.search(r"__v(\d+)$", ref)
        if match:
            return f"{definition_id}__v{int(match.group(1)) + 1}"
        return f"{definition_id}__v2"

    async def _add_columns_to_table(
        self,
        table_name: str,
        fields: list[tuple[str, str, bool]],
    ):
        for field_name, field_type, nullable in fields:
            safe_field_name = self._quoted_identifier(field_name)
            safe_field_type = self._validated_column_type(field_type)
            is_nullable_type = safe_field_type.lower().startswith(
                "nullable("
            ) and safe_field_type.endswith(")")

            if nullable and not is_nullable_type:
                safe_field_type = f"Nullable({safe_field_type})"
            elif not nullable and is_nullable_type:
                # Keep the physical type aligned with the nullable flag.
                safe_field_type = safe_field_type[
                    safe_field_type.find("(") + 1 : -1
                ].strip()

            query = (
                f"ALTER TABLE {self._qualified_table_name(table_name)} "
                f"ADD COLUMN IF NOT EXISTS {safe_field_name} {safe_field_type}"
            )
            await self.client.command(query)

    async def find_resource_type_schema_by_slug(self, slug: str):
        if not await self.is_connected():
            return None

        definition = await self.find_resource_type_by_slug(slug)
        if definition is None:
            return None

        table_name = f"data_{slug}"

        try:
            result = await self.client.query(
                f"DESCRIBE TABLE {self._qualified_table_name(table_name)}"
            )
            column_names = [
                "name",
                "type",
                "default_type",
                "default_expression",
                "comment",
                "codec_expression",
                "ttl_expression",
            ]

            columns = []
            for row in result.result_rows:
                row_dict = {}
                for index, key in enumerate(column_names):
                    row_dict[key] = row[index] if index < len(row) else None
                columns.append(row_dict)

            return {
                "slug": slug,
                "type": str(CollectionType.DATA),
                "table": f"metranova.{table_name}",
                "columns": columns,
            }
        except Exception as e:
            logger.error(f"Error retrieving schema for slug '{slug}': {e}")
            return None

    async def create_data_table(
        self,
        slug: str,
        primary_key: list[str],
        ttl: str,
        fields: list[tuple[str, str, bool]],
    ):
        field_columns = []
        for f in fields:
            safe_field_name = self._quoted_identifier(f[0])
            safe_field_type = self._validated_column_type(f[1])
            col = f"{safe_field_name} {safe_field_type}"
            if f[2] is False:
                col += " NOT NULL"
            field_columns.append(col)

        safe_primary_keys = ["insert_time"] + [
            self._quoted_identifier(key) for key in primary_key
        ]
        key_columns = ", ".join(["collector_id", *safe_primary_keys])

        table_name = f"data_{slug}"
        on_cluster_clause = await self._get_on_cluster_clause(self.data_engine)
        ttl_interval = self._render_ttl_interval(ttl)
        query = f"""
        CREATE TABLE {self._qualified_table_name(table_name)}{on_cluster_clause}
        (
            collector_id LowCardinality(String) NOT NULL,
            policy_level LowCardinality(String) NOT NULL,
            policy_scope Array(LowCardinality(String)) NOT NULL,
            policy_originator LowCardinality(String) NOT NULL,
            insert_time DateTime DEFAULT now(),
            {",\n".join(field_columns)},
            ext JSON
        )
        ENGINE = {self._validated_engine_name(self.data_engine)}()
        ORDER BY ({key_columns})
        PRIMARY KEY ({key_columns})
        PARTITION BY toYYYYMM(insert_time)
        TTL insert_time + {ttl_interval};
        """

        try:
            await self.client.command(query)
        except Exception as e:
            logger.exception(e)
            raise

    async def create_meta_table(
        self,
        slug: str,
        fields: list[MetadataField],
        primary_key: list[str],
    ):
        field_columns = []
        for f in fields:
            safe_field_name = self._quoted_identifier(f.name)
            safe_field_type = self._validated_column_type(f.type)
            col = f"{safe_field_name} {safe_field_type}"
            if f.nullable is False:
                col += " NOT NULL"
            field_columns.append(col)

        safe_primary_keys = [self._quoted_identifier(key) for key in primary_key]

        table_name = f"meta_{slug}"
        on_cluster_clause = await self._get_on_cluster_clause(self.metadata_engine)
        query = f"""
        CREATE TABLE {self._qualified_table_name(table_name)}{on_cluster_clause} (
            id String NOT NULL,
            ref String NOT NULL,
            hash String NOT NULL,
            created_at DateTime DEFAULT now() NOT NULL,
            updated_at DateTime DEFAULT now() NOT NULL,
            tag Array(LowCardinality(String)), 
            policy_level LowCardinality(String) NOT NULL,
            policy_scope Array(LowCardinality(String)) NOT NULL,
            policy_originator LowCardinality(String) NOT NULL,
            {",\n".join(field_columns)},
            ext JSON
        )
        ENGINE = {self._validated_engine_name(self.metadata_engine)}()
        ORDER BY (id, {', '.join(safe_primary_keys)})
        PRIMARY KEY (id, {', '.join(safe_primary_keys)})
        PARTITION BY toYYYYMM(created_at);
        """

        try:
            return await self.client.command(query)
        except Exception as e:
            logger.exception(e)
            raise

    async def update_resource_type(
        self,
        slug: str,
        fields: list[CollectionField] | None = None,
        meta_fields: list[MetadataField] | None = None,
        consumer_config_updates: dict | None = None,
        ext_updates: dict | None = None,
    ) -> tuple[bool, str]:
        if not await self.is_connected():
            return False, "Couldn't connect to Clickhouse"

        current = await self.find_resource_type_by_slug(slug)
        if current is None:
            return False, f"Resource type with slug '{slug}' not found"

        new_fields = fields or []
        new_meta_fields = meta_fields or []

        config_updates = consumer_config_updates or {}
        ext_updates = ext_updates or {}

        if (
            not new_fields
            and not new_meta_fields
            and not config_updates
            and not ext_updates
        ):
            return False, "No additive updates provided"

        current_def = self._definition_to_dict(current)

        existing_data = current_def.get("data_fields") or []
        normalized_data = [
            self._normalize_data_field_tuple(field) for field in existing_data
        ]
        existing_data_names = {field[0] for field in normalized_data}

        duplicate_field = next(
            (
                field.field_name
                for field in new_fields
                if field.field_name in existing_data_names
            ),
            None,
        )
        if duplicate_field is not None:
            return False, f"Field '{duplicate_field}' already exists"

        existing_meta = current_def.get("meta_fields") or []
        normalized_meta = [
            self._normalize_meta_field_tuple(field) for field in existing_meta
        ]
        existing_meta_names = {field[0] for field in normalized_meta}

        duplicate_meta_field = next(
            (
                field.name
                for field in new_meta_fields
                if field.name in existing_meta_names
            ),
            None,
        )
        if duplicate_meta_field is not None:
            return False, f"Meta field '{duplicate_meta_field}' already exists"

        ch_types = await self._get_ch_types()

        data_fields_to_add = []
        for field in new_fields:
            canonical_type = self._canonicalize_column_type(field.field_type, ch_types)
            data_fields_to_add.append(
                (field.field_name, canonical_type, field.nullable)
            )

        meta_fields_to_add = []
        for field in new_meta_fields:
            if field.type.lower() == "reference":
                canonical_type = "String"
            else:
                canonical_type = self._canonicalize_column_type(field.type, ch_types)
            meta_fields_to_add.append(
                (field.name, canonical_type, field.nullable, field.table or "")
            )

        if not data_fields_to_add and not meta_fields_to_add:
            return False, "No additive updates provided"

        try:
            if data_fields_to_add:
                await self._add_columns_to_table(f"data_{slug}", data_fields_to_add)
            if meta_fields_to_add:
                await self._add_columns_to_table(
                    f"meta_{slug}",
                    [
                        (field_name, field_type, nullable)
                        for field_name, field_type, nullable, _ in meta_fields_to_add
                    ],
                )
        except Exception as e:
            logger.exception(f"Error altering schema for slug '{slug}': {e}")
            return False, "Error updating table schema"

        merged_data_fields = [*normalized_data, *data_fields_to_add]
        merged_meta_fields = [*normalized_meta, *meta_fields_to_add]

        new_ref = self._bump_ref_version(current_def["ref"], current_def["id"])
        row = [
            current_def["id"],
            new_ref,
            current_def["name"],
            current_def["slug"],
            merged_meta_fields,
            merged_data_fields,
            current_def.get("identifier") or [],
            current_def["ttl"],
            current_def["engine_type"],
            current_def["is_replicated"],
        ]

        try:
            await self.client.insert(
                database=self.database,
                table="definition",
                data=[row],
                column_names=[
                    "id",
                    "ref",
                    "name",
                    "slug",
                    "meta_fields",
                    "data_fields",
                    "identifier",
                    "ttl",
                    "engine_type",
                    "is_replicated",
                ],
            )
            return True, f"Resource type '{slug}' updated to {new_ref}"
        except Exception as e:
            logger.exception(f"Error writing updated definition for slug '{slug}': {e}")
            return False, "Error persisting updated definition"

    async def find_data_type_by_slug(self, slug: str) -> dict | None:
        """Return the latest definition row for a data type, or None."""
        result = await self.client.query(
            f"SELECT * FROM {self._qualified_table_name('definition')}"
            " WHERE slug = {slug:String} AND type = 'data' AND notEmpty(data_fields)"
            # updated_at has second resolution; break ties on the ref version.
            " ORDER BY updated_at DESC, toUInt64OrZero(splitByString('__v', ref)[-1]) DESC"
            " LIMIT 1",
            parameters={"slug": slug},
        )
        rows = list(result.named_results())
        return rows[0] if rows else None

    async def get_table_columns(self, table_name: str) -> dict[str, str]:
        """Return {column_name: column_type} for a table via DESCRIBE."""
        result = await self.client.query(
            f"DESCRIBE TABLE {self._qualified_table_name(table_name)}"
        )
        return {row[0]: row[1] for row in getattr(result, "result_rows", None) or []}

    async def add_data_columns(self, slug: str, column_names: list[str]) -> None:
        """Add Nullable(String) columns to data_<slug> (ON CLUSTER when clustered)."""
        if not column_names:
            return
        on_cluster_clause = await self._get_on_cluster_clause(self.data_engine)
        clauses = ", ".join(
            f"ADD COLUMN IF NOT EXISTS {self._quoted_identifier(name)} Nullable(String)"
            for name in column_names
        )
        await self.client.command(
            f"ALTER TABLE {self._qualified_table_name(f'data_{slug}')}"
            f"{on_cluster_clause} {clauses}"
        )

    async def drop_data_columns(self, slug: str, column_names: list[str]) -> None:
        """Drop columns from data_<slug> (ON CLUSTER when clustered)."""
        if not column_names:
            return
        on_cluster_clause = await self._get_on_cluster_clause(self.data_engine)
        clauses = ", ".join(
            f"DROP COLUMN IF EXISTS {self._quoted_identifier(name)}"
            for name in column_names
        )
        await self.client.command(
            f"ALTER TABLE {self._qualified_table_name(f'data_{slug}')}"
            f"{on_cluster_clause} {clauses}"
        )

    async def write_data_definition_version(self, current, data_fields) -> str:
        """Insert a new 'data' definition version with the given data_fields.

        Everything else (id, name, slug, meta_fields, identifier, ttl, engine_type,
        is_replicated) is carried over from ``current``. Returns the new ref.
        """
        current_def = self._definition_to_dict(current)
        new_ref = self._bump_ref_version(current_def["ref"], current_def["id"])
        row = [
            current_def["id"],
            new_ref,
            current_def["name"],
            current_def["slug"],
            "data",
            [
                self._normalize_meta_field_tuple(f)
                for f in current_def.get("meta_fields") or []
            ],
            [self._normalize_data_field_tuple(f) for f in data_fields],
            current_def.get("identifier") or [],
            current_def.get("ttl") or "",
            current_def["engine_type"],
            current_def["is_replicated"],
        ]
        await self.client.insert(
            database=self.database,
            table="definition",
            data=[row],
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
                "engine_type",
                "is_replicated",
            ],
        )
        return new_ref

    _METADATA_LINK_COLUMNS = [
        "id",
        "ref",
        "meta_slug",
        "data_slug",
        "match",
        "id_name",
        "ref_name",
        "id_column_created",
    ]

    async def find_metadata_links(
        self,
        meta_slug: str | None = None,
        data_slug: str | None = None,
        link_id: str | None = None,
    ) -> list[dict]:
        conditions = []
        parameters = {}
        for column, value in (
            ("meta_slug", meta_slug),
            ("data_slug", data_slug),
            ("id", link_id),
        ):
            if value is not None:
                conditions.append(f"{column} = {{{column}:String}}")
                parameters[column] = value
        where = f" WHERE {' AND '.join(conditions)}" if conditions else ""
        result = await self.client.query(
            f"SELECT {', '.join(self._METADATA_LINK_COLUMNS)}, updated_at"
            f" FROM {self._qualified_table_name('metadata_link')}{where}"
            " ORDER BY data_slug, id, updated_at DESC LIMIT 1 BY id",
            parameters=parameters,
        )
        return list(result.named_results())

    async def insert_metadata_link(self, link: dict) -> None:
        await self.client.insert(
            database=self.database,
            table="metadata_link",
            data=[[link[c] for c in self._METADATA_LINK_COLUMNS]],
            column_names=self._METADATA_LINK_COLUMNS,
        )

    async def delete_metadata_link(self, link_id: str) -> None:
        await self.client.command(
            f"DELETE FROM {self._qualified_table_name('metadata_link')} WHERE id = %s",
            parameters=[link_id],
        )

    def _normalize_data_field_tuple(self, field) -> tuple[str, str, bool]:
        if isinstance(field, dict):
            return (
                field.get("field_name"),
                field.get("field_type"),
                field.get("nullable", True),
            )
        return (field[0], field[1], field[2])

    def _normalize_meta_field_tuple(self, field) -> tuple[str, str, bool, str]:
        if isinstance(field, dict):
            return (
                field.get("field_name"),
                field.get("field_type"),
                field.get("nullable", True),
                field.get("table") or "",
            )
        if len(field) >= 4:
            return (field[0], field[1], field[2], field[3] or "")
        return (field[0], field[1], field[2], "")

    async def _ensure_definition_table(self) -> None:
        if not await self.is_connected():
            await self.connect()

        definition_table = self._qualified_table_name("definition")
        result = await self.client.query(f"EXISTS TABLE {definition_table}")
        rows = getattr(result, "result_rows", None) or []
        exists = False
        if rows:
            first_row = rows[0]
            first_value = first_row
            if isinstance(first_row, dict):
                first_value = next(iter(first_row.values()), 0)
            elif isinstance(first_row, (list, tuple)) and first_row:
                first_value = first_row[0]

            if isinstance(first_value, bool):
                exists = first_value
            else:
                try:
                    exists = int(first_value) == 1
                except TypeError, ValueError:
                    # Some test doubles return non-EXISTS-shaped rows; avoid hard failure.
                    exists = True

        if exists:
            return

        on_cluster_clause = await self._get_on_cluster_clause(self.metadata_engine)

        # TODO: Consider ENGINE type for this table. Maybe it should always be a
        # MergeTree?
        await self.client.command(f"""
            CREATE TABLE IF NOT EXISTS {definition_table}{on_cluster_clause}
            (
                id String,
                ref String,
                name String,
                slug String,
                type Enum8('data' = 1, 'metadata' = 2),
                meta_fields Array(Tuple(
                    field_name String,
                    field_type String,
                    nullable Bool,
                    table String
                )),
                data_fields Array(Tuple(
                    field_name String,
                    field_type String,
                    nullable Bool,
                )),
                identifier Array(String),
                ttl String,
                engine_type String DEFAULT 'CoalescingMergeTree',
                is_replicated Bool DEFAULT true,
                updated_at DateTime DEFAULT now()
            )
            ENGINE = {self._validated_engine_name(self.metadata_engine)}()
            ORDER BY ref
        """)

    async def _get_ch_types(self):
        names = await self.client.query("SELECT name FROM system.data_type_families")
        if hasattr(names, "named_results"):
            results = list(names.named_results())
            types = [row["name"] for row in results if "name" in row]
        elif hasattr(names, "result_rows"):
            types = [row[0] for row in names.result_rows if row]
        elif hasattr(names, "result_columns"):
            types = list(names.result_columns[0]) if names.result_columns else []
        else:
            types = []
        return types

    async def _get_on_cluster_clause(self, engine_name: str | None = None) -> str:
        cluster_info = await self.get_cluster_info()

        if cluster_info.get("mode") != "clustered":
            if engine_name and self._is_replicated_engine(engine_name):
                raise RuntimeError(
                    f"Engine '{engine_name}' requires clustered mode and an ON CLUSTER target"
                )
            return ""

        cluster_name = cluster_info.get("cluster_name")
        if not cluster_name:
            raise RuntimeError(
                "Clustered mode detected but no cluster name was resolved"
            )

        safe_cluster_name = str(cluster_name).replace("'", "\\'")
        return f" ON CLUSTER '{safe_cluster_name}'"

    async def get_cluster_info(self, force_refresh: bool = False):
        if self._cluster_info_cache is not None and not force_refresh:
            return self._cluster_info_cache

        rows = []
        if self.client is not None:
            try:
                result = await self.client.query("""
                    SELECT
                        cluster,
                        shard_num,
                        replica_num,
                        host_name,
                        host_address,
                        port
                    FROM system.clusters
                    WHERE is_local = 0
                    ORDER BY cluster, shard_num, replica_num
                """)
                rows = getattr(result, "result_rows", None) or []
            except Exception as exc:
                if self.cluster_name:
                    logger.warning(
                        "Unable to query system.clusters (%s). Falling back to CLICKHOUSE_CLUSTER_NAME=%s",
                        exc,
                        self.cluster_name,
                    )
                else:
                    logger.warning(
                        "Unable to query system.clusters (%s). Falling back to standalone mode",
                        exc,
                    )

        discovered_clusters = []
        for row in rows:
            if not row:
                continue
            cluster = row.get("cluster") if isinstance(row, dict) else row[0]
            if (
                isinstance(cluster, str)
                and cluster
                and cluster not in discovered_clusters
            ):
                discovered_clusters.append(cluster)

        if self.cluster_name:
            if discovered_clusters and self.cluster_name not in discovered_clusters:
                logger.warning(
                    "Configured CLICKHOUSE_CLUSTER_NAME=%s not found in discovered clusters %s. Using configured value.",
                    self.cluster_name,
                    discovered_clusters,
                )
            cluster_info = {
                "mode": "clustered",
                "cluster_name": self.cluster_name,
                "clusters": rows,
            }
        elif discovered_clusters:
            cluster_info = {
                "mode": "clustered",
                "cluster_name": discovered_clusters[0],
                "clusters": rows,
            }
        else:
            cluster_info = {"mode": "standalone", "clusters": rows}

        self._cluster_info_cache = cluster_info
        return cluster_info

    async def ensure_transformer_table(self):
        if not await self.is_connected():
            await self.connect()

        table_name = self._qualified_table_name("transformer")

        result = await self.client.query(f"EXISTS TABLE {table_name}")
        rows = getattr(result, "result_rows", None) or []
        exists = False
        if rows:
            first_row = rows[0]
            first_value = first_row
            if isinstance(first_row, dict):
                first_value = next(iter(first_row.values()), 0)
            elif isinstance(first_row, (list, tuple)) and first_row:
                first_value = first_row[0]

            if isinstance(first_value, bool):
                exists = first_value
            else:
                try:
                    exists = int(first_value) == 1
                except TypeError, ValueError:
                    # Some test doubles return non-EXISTS-shaped rows; avoid hard failure.
                    exists = True
        if exists:
            return

        on_cluster_clause = await self._get_on_cluster_clause(self.metadata_engine)

        await self.client.command(f"""
            CREATE TABLE IF NOT EXISTS {table_name}{on_cluster_clause}
            (
                id String,                -- Stable identifier (e.g., 'trans_interface_std')
                ref String,               -- Immutable snapshot (e.g., 'trans_interface_std__v1')
                definition_ref String,    -- Downstream join to the specific Definition snapshot ('def_int_01__v1')
                
                name String,              
                slug String,              
                description String,       
                match_field String,
                updated_at DateTime DEFAULT now()
            )
            ENGINE = {self._validated_engine_name(self.metadata_engine)}()
            ORDER BY (ref);
        """)

    async def ensure_transformer_column_table(self):
        if not await self.is_connected():
            await self.connect()

        table_name = self._qualified_table_name("transformer_column")

        result = await self.client.query(f"EXISTS TABLE {table_name}")
        rows = getattr(result, "result_rows", None) or []
        exists = False
        if rows:
            first_row = rows[0]
            first_value = first_row
            if isinstance(first_row, dict):
                first_value = next(iter(first_row.values()), 0)
            elif isinstance(first_row, (list, tuple)) and first_row:
                first_value = first_row[0]

            if isinstance(first_value, bool):
                exists = first_value
            else:
                try:
                    exists = int(first_value) == 1
                except TypeError, ValueError:
                    # Some test doubles return non-EXISTS-shaped rows; avoid hard failure.
                    exists = True

        on_cluster_clause = await self._get_on_cluster_clause(self.metadata_engine)

        await self.client.command(f"""
            CREATE TABLE IF NOT EXISTS {table_name}{on_cluster_clause}
            (
                id String,
                transformer_ref String,   -- Links strictly to 'trans_int_std__v1'
                target_column String,     
                match_value Nullable(String),
                vendor_match_field Nullable(String),
                vendor_match_value Nullable(String),
                operation String,
                config String, -- JSON
                default_value Nullable(String),
                `order` UInt16 DEFAULT 0
            )
            ENGINE = {self._validated_engine_name(self.metadata_engine)}()
            ORDER BY (transformer_ref, target_column, id);
        """)

    async def ensure_resource_configuration_table(self):
        if not await self.is_connected():
            await self.connect()

        table_name = self._qualified_table_name("resource_configuration")

        result = await self.client.query(f"EXISTS TABLE {table_name}")
        rows = getattr(result, "result_rows", None) or []
        exists = False
        if rows:
            first_row = rows[0]
            first_value = first_row
            if isinstance(first_row, dict):
                first_value = next(iter(first_row.values()), 0)
            elif isinstance(first_row, (list, tuple)) and first_row:
                first_value = first_row[0]

            if isinstance(first_value, bool):
                exists = first_value
            else:
                try:
                    exists = int(first_value) == 1
                except TypeError, ValueError:
                    # Some test doubles return non-EXISTS-shaped rows; avoid hard failure.
                    exists = True
        if exists:
            return

        on_cluster_clause = await self._get_on_cluster_clause(self.metadata_engine)

        await self.client.command(f"""
            CREATE TABLE IF NOT EXISTS {table_name}{on_cluster_clause}
            (
                id String,                -- Stable identifier (e.g., 'example_telegraf')
                ref String,               -- Immutable snapshot ('example_telegraf__v1')

                name String,
                slug String,
                resource_type String,     -- definition slug this config collects for
                collector_plugin String,  -- e.g., 'telegraf_vscode'
                interval UInt32 DEFAULT 60,
                timeout UInt32 DEFAULT 15,

                field_mappings Array(Tuple(
                    field_name String,
                    oid String,
                    is_tag Bool,
                    secondary_index_table Nullable(String),
                    secondary_index_use Nullable(Bool)
                )),
                node_selectors Array(Tuple(
                    type String,
                    value String
                )),

                updated_at DateTime DEFAULT now()
            )
            ENGINE = {self._validated_engine_name(self.metadata_engine)}()
            ORDER BY (ref);
        """)

    async def ensure_nodes_table(self):
        if not await self.is_connected():
            await self.connect()

        table_name = self._qualified_table_name("nodes")

        result = await self.client.query(f"EXISTS TABLE {table_name}")
        rows = getattr(result, "result_rows", None) or []
        exists = False
        if rows:
            first_row = rows[0]
            first_value = first_row
            if isinstance(first_row, dict):
                first_value = next(iter(first_row.values()), 0)
            elif isinstance(first_row, (list, tuple)) and first_row:
                first_value = first_row[0]

            if isinstance(first_value, bool):
                exists = first_value
            else:
                try:
                    exists = int(first_value) == 1
                except (TypeError, ValueError):
                    # Some test doubles return non-EXISTS-shaped rows; avoid hard failure.
                    exists = True
        if exists:
            return

        on_cluster_clause = await self._get_on_cluster_clause(self.metadata_engine)

        await self.client.command(f"""
            CREATE TABLE IF NOT EXISTS {table_name}{on_cluster_clause}
            (
                node_id String,

                host String,
                port UInt16,
                community String,

                name String,
                make String,
                model String,

                updated_at DateTime64(6) DEFAULT now64(6)
            )
            ENGINE = {self._validated_engine_name(self.metadata_engine)}()
            ORDER BY (node_id);
        """)

    async def ensure_metadata_link_table(self):
        if not await self.is_connected():
            await self.connect()

        table_name = self._qualified_table_name("metadata_link")

        result = await self.client.query(f"EXISTS TABLE {table_name}")
        if self._exists_result_to_bool(result):
            return

        on_cluster_clause = await self._get_on_cluster_clause(self.metadata_engine)

        await self.client.command(f"""
            CREATE TABLE IF NOT EXISTS {table_name}{on_cluster_clause}
            (
                id String,                -- link_<data_slug>__<ref_name>
                ref String,               -- <id>__v<N>
                meta_slug String,
                data_slug String,
                match String,             -- JSON: [["<data_field>", "eq"|"in_prefix", "<meta_field>"], ...]
                id_name String,
                ref_name String,
                id_column_created Bool,   -- true if the link added id_name to the data table
                updated_at DateTime DEFAULT now()
            )
            ENGINE = {self._validated_engine_name(self.metadata_engine)}()
            ORDER BY (data_slug, id);
        """)

    async def restart_pipelines(self):
        try:
            if self.container_manager == "kubernetes":
                for pl in self.pipelines:
                    restart_deployment(pl)
        except Exception as e:
            logger.exception(e)
