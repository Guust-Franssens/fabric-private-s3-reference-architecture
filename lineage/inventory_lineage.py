"""
purpose: turn the frozen artifacts of one inventory `dbt build` (dbt-spark `method: session` or dbt-polars) into
         OpenLineage RunEvent dicts whose dataset identities are the same for both engines, so the two lineage
         graphs merge at the raw OneLake files and name the shared Polaris catalog the same way.
usage:   both notebooks add `<payload root>/lineage` to `sys.path`, then:

             import inventory_lineage
             events = inventory_lineage.openlineage_events(
                 project_dir, frozen_dir, engine="spark", catalog_uri=POLARIS_URI, warehouse=POLARIS_CATALOG,
                 raw_namespace=onelake_namespace(WORKSPACE_ID),  # abfss://<workspace>@<the runtime's OneLake host>
                 raw_root=f"{LAKEHOUSE_ID}/{RAW_SHORTCUT_PATH}", profiles_dir=profiles_dir, target="fabric",
             )
             text = inventory_lineage.events_json(events)
             inventory_lineage.assert_no_secrets(text, [credential, client_id, client_secret, token])

The module is standalone (it travels alone inside the notebook payload) and imports openlineage-dbt 1.56.0 only
when events are built, so the identity and secret-scan helpers work without it.

Why a shim: openlineage-dbt's artifact processor raises NotImplementedError for dbt-spark `method: session`
(`extract_namespace`, processor.py:1381-1399, reached from `extract_dataset_namespace` at :1254-1256) and for
dbt-polars `local` catalogs such as the raw CSV source (`_node_identity` :1004-1010 -> `_dataset_identity`
:1049-1053 -> polars.py `PolarsCatalog.dataset_identity`). `_InventoryProcessor` (built by `_processor_class`)
subclasses `DbtLocalArtifactProcessor` and overrides exactly:
- `get_dbt_metadata` (local.py): read the profile from the given profiles dir and target, never from the
  `profiles_dir` recorded in run_results.json;
- `extract_dataset_namespace` (processor.py:1254): check the profile type is the engine, set the dataset namespace
  to the canonical Polaris URI; for polars also check that the models' catalog IS that Polaris catalog;
- `_node_identity` (processor.py:1004): Iceberg tables and raw sources get the engine-independent identities;
- `get_column_lineage` (processor.py:1513): Spark column origins bypass node identity (:1540-1545), so every input
  field is mapped back to the identity of the model input it names; a column whose origin cannot be mapped (for
  example a CTE name, when `select *` hides the base column from openlineage-sql) is omitted, and a facet left
  with no column is dropped. `openlineage_events` re-checks the result on the serialized events
  (`_enforce_column_lineage`).
"""

from __future__ import annotations

import functools
import ipaddress
import json
import logging
import os
from collections.abc import Iterable
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit

DEFAULT_PRODUCER = "https://github.com/Guust-Franssens/fabric-private-s3-reference-architecture/tree/main/lineage"
ENGINES = ("spark", "polars")
ICEBERG_NODE_TYPES = ("model", "seed", "snapshot")

_DEFAULT_PORTS = {"http": 80, "https": 443}
_LOG = logging.getLogger(__name__)


def job_namespace(engine: str) -> str:
    """The OpenLineage job namespace of one engine, so the engines' jobs never merge."""
    if engine not in ENGINES:
        raise ValueError(f"engine must be one of {ENGINES}, got {engine!r}")
    return f"fabric-inventory-{engine}"


def _canonical_host(host: str) -> str:
    host = host.lower()
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return host
    return f"[{address.compressed}]" if address.version == 6 else address.compressed


def canonical_catalog_uri(uri: str) -> str:
    """The Polaris REST catalog URI as openlineage-dbt's polars integration names its namespace.

    Mirrors polars.py `_resolve_catalog` for `pyiceberg_type: rest` without `prefix`: lowercase scheme and host,
    IP addresses in canonical form, default port dropped, user info, query and fragment dropped, trailing slashes
    of the path removed. The error message never echoes the URI (it could carry user info).
    """
    parts = urlsplit(str(uri).strip())
    scheme = parts.scheme.lower()
    if scheme not in _DEFAULT_PORTS or not parts.hostname:
        raise ValueError("catalog_uri must be an http(s) URL with a host")
    host = _canonical_host(parts.hostname)
    try:
        port = parts.port
    except ValueError:
        raise ValueError("catalog_uri has an invalid port") from None
    if port is not None and port != _DEFAULT_PORTS[scheme]:
        host = f"{host}:{port}"
    return f"{scheme}://{host}{parts.path.rstrip('/')}"


def _require(value: Any, label: str) -> str:
    text = str(value or "").strip()
    if not text:
        raise ValueError(f"{label} must not be empty")
    return text


def iceberg_identity(catalog_uri: str, warehouse: str, schema: str, alias: str) -> tuple[str, str]:
    """(namespace, name) of an Iceberg table in the Polaris catalog, identical for both engines."""
    warehouse = _require(warehouse, "warehouse")
    if "://" in warehouse:
        raise ValueError("warehouse must be the Polaris catalog name, not a storage URL")
    name = f"{warehouse}.{_require(schema, 'schema')}.{_require(alias, 'alias')}"
    return canonical_catalog_uri(catalog_uri), name


def raw_identity(raw_namespace: str, raw_root: str, location: str) -> tuple[str, str]:
    """(namespace, name) of a raw file: the OneLake workspace URI and `<lakehouse>/<folder>/<file>`."""
    namespace = _require(raw_namespace, "raw_namespace").rstrip("/")
    root = _require(raw_root, "raw_root").rstrip("/")
    return namespace, f"{root}/{_require(location, 'external.location')}"


@dataclass(frozen=True)
class _Settings:
    engine: str
    catalog_namespace: str
    warehouse: str
    raw_namespace: str
    raw_root: str

    def table(self, schema: str, alias: str) -> tuple[str, str]:
        """Identity of an Iceberg table in the Polaris catalog."""
        return iceberg_identity(self.catalog_namespace, self.warehouse, schema, alias)

    def raw_file(self, location: str) -> tuple[str, str]:
        """Identity of a raw source file under the OneLake raw root."""
        return raw_identity(self.raw_namespace, self.raw_root, location)


def _settings(engine: str, catalog_uri: str, warehouse: str, raw_namespace: str, raw_root: str) -> _Settings:
    job_namespace(engine)
    settings = _Settings(
        engine, canonical_catalog_uri(catalog_uri), _require(warehouse, "warehouse"), raw_namespace, raw_root
    )
    settings.table("schema", "table")
    settings.raw_file("file")
    return settings


def _payload_text(payload: str | bytes) -> str:
    if isinstance(payload, bytes):
        return payload.decode("utf-8", errors="surrogateescape")
    return payload


def secret_hits(payload: str | bytes, secrets: Iterable[str | None]) -> list[int]:
    """Positions (in `secrets`) of the secrets that occur in `payload`, raw or JSON-escaped.

    Returns indexes, never secret text, so the result is safe to print. Empty and None secrets are ignored.
    """
    text = _payload_text(payload)
    hits = []
    for index, secret in enumerate(secrets):
        if not secret:
            continue
        forms = {secret, json.dumps(secret)[1:-1], json.dumps(secret, ensure_ascii=False)[1:-1]}
        if any(form and form in text for form in forms):
            hits.append(index)
    return hits


def assert_no_secrets(payload: str | bytes, secrets: Iterable[str | None], label: str = "payload") -> None:
    """Raise ValueError (with a message that holds no secret) if any of `secrets` occurs in `payload`."""
    hits = secret_hits(payload, secrets)
    if hits:
        raise ValueError(f"{label} contains {len(hits)} known secret value(s) (positions {hits}); refusing it")


def events_json(events: list[dict]) -> str:
    """The JSON array written to `Files/exports/openlineage/<engine>/<EXECUTION_ID>.json`."""
    return json.dumps(events, indent=1, sort_keys=True)


def _enforce_column_lineage(event: dict) -> int:
    """Drop column-lineage facets naming a dataset that is not an input of the event; return how many."""
    inputs = {(d.get("namespace"), d.get("name")) for d in event.get("inputs") or []}
    dropped = 0
    for output in event.get("outputs") or []:
        facet = (output.get("facets") or {}).get("columnLineage")
        if not facet:
            continue
        names = {
            (f.get("namespace"), f.get("name"))
            for field in (facet.get("fields") or {}).values()
            for f in field.get("inputFields") or []
        }
        if not names <= inputs:
            del output["facets"]["columnLineage"]
            dropped += 1
    return dropped


@functools.cache
def _processor_class() -> type:  # pylint: disable=too-many-statements
    """The openlineage-dbt processor subclass; imported lazily so the helpers above need no openlineage."""
    # pylint: disable=import-outside-toplevel,import-error
    import attr
    from openlineage.common.provider.dbt.local import DbtLocalArtifactProcessor
    from openlineage.common.provider.dbt.polars import parse_polars_profile

    class _InventoryProcessor(DbtLocalArtifactProcessor):
        """Artifact processor with engine-independent dataset identities (see the module docstring)."""

        def __init__(self, project_dir: str, target_dir: str, *, settings: _Settings, profiles_dir: str, **kwargs):
            super().__init__(
                project_dir,
                target_path=os.path.abspath(target_dir),
                job_namespace=job_namespace(settings.engine),
                **kwargs,
            )
            self.settings = settings
            self.profiles_dir = profiles_dir

        def get_dbt_metadata(self):
            """Upstream loading, but the profile comes from the caller's `profiles_dir` and `target`."""
            manifest = self.load_metadata(self.manifest_path, list(range(2, 13)), self.logger)
            run_result = self.load_metadata(self.run_result_path, list(range(2, 7)), self.logger)
            try:
                catalog = self.load_metadata(self.catalog_path, [1], self.logger)
            except FileNotFoundError:
                catalog = None
            profiles = self.load_yaml_with_jinja(os.path.join(self.profiles_dir, "profiles.yml"))
            try:
                profile = profiles[self.profile_name]["outputs"][self.target]
            except (KeyError, TypeError):
                raise ValueError(
                    f"profiles.yml has no output {self.target!r} for profile {self.profile_name!r}"
                ) from None
            return manifest, run_result, profile, catalog

        def extract_dataset_namespace(self, profile: dict):
            """Replace upstream detection (which rejects Spark `method: session`) with the Polaris URI."""
            adapter = profile.get("type")
            if adapter != self.settings.engine:
                raise ValueError(f"profile type {adapter!r} does not match engine {self.settings.engine!r}")
            if adapter == "polars":
                self._check_polars_catalogs(profile)
            # upstream also assigns these outside __init__ (processor.py:1254-1256)
            self.dataset_namespace = self.settings.catalog_namespace  # pylint: disable=attribute-defined-outside-init
            self.dataset_symlink_namespace = None  # pylint: disable=attribute-defined-outside-init

        def _check_polars_catalogs(self, profile: dict) -> None:
            """Fail unless every polars table lives in the Polaris catalog named by catalog_uri and warehouse.

            Uses upstream `parse_polars_profile`, which reads only the catalog type, uri, warehouse and prefix
            keys of the profile (never the credential), so the identity cannot silently diverge from the
            catalog dbt-polars actually wrote to.
            """
            catalogs = parse_polars_profile(profile, self.project_dir)
            expected = (self.settings.catalog_namespace, self.settings.warehouse)
            for node in self.manifest.get("nodes", {}).values():
                if node.get("resource_type") not in ICEBERG_NODE_TYPES:
                    continue
                alias = (node.get("config") or {}).get("catalog") or node.get("database")
                try:
                    resolved = catalogs.get(alias)
                except NotImplementedError:
                    raise ValueError(f"dbt-polars catalog {alias!r} is not defined in the profile") from None
                if (resolved.namespace, resolved.catalog) != expected:
                    raise ValueError(
                        f"dbt-polars catalog {alias!r} is not the Polaris catalog given by catalog_uri and warehouse"
                    )

        def _node_identity(self, node) -> tuple[str, str]:
            meta = node.metadata_node
            if node.type == "source":
                location = (meta.get("external") or {}).get("location")
                if not location:
                    raise ValueError(f"source {meta.get('unique_id')!r} has no external.location")
                return self.settings.raw_file(location)
            return self.settings.table(meta["schema"], meta["alias"])

        def get_column_lineage(self, namespace: str, compiled_sql: str, inputs=()):  # pylint: disable=too-many-locals
            """Upstream column lineage with every origin remapped to the identity of the input it names."""
            facet = super().get_column_lineage(namespace, compiled_sql, inputs)
            if facet is None:
                return None
            lookup: dict[tuple[str, str], tuple[str, str] | None] = {}
            for node in inputs:
                identity = self._node_identity(node)
                lookup[identity] = identity
                meta = node.metadata_node
                for database in (meta.get("database"), None):
                    key = (namespace, self._format_dataset_name(database, meta["schema"], self._node_table(node)))
                    if lookup.setdefault(key, identity) != identity:
                        lookup[key] = None
            fields = {}
            for column, field in facet.fields.items():
                identities = [lookup.get((item.namespace, item.name)) for item in field.inputFields]
                if None in identities:
                    # e.g. openlineage-sql names a CTE when `select *` hides the base column; omit the column
                    self.logger.info("column lineage of %r does not resolve to an input dataset; omitted", column)
                    continue
                remapped = [
                    attr.evolve(item, namespace=identity[0], name=identity[1])
                    for item, identity in zip(field.inputFields, identities, strict=True)
                ]
                fields[column] = attr.evolve(field, inputFields=remapped)
            return attr.evolve(facet, fields=fields) if fields else None

    return _InventoryProcessor


def openlineage_events(  # pylint: disable=too-many-arguments,too-many-locals
    project_dir: str,
    target_dir: str,
    *,
    engine: str,
    catalog_uri: str,
    warehouse: str,
    raw_namespace: str,
    raw_root: str,
    profiles_dir: str,
    target: str,
    producer: str = DEFAULT_PRODUCER,
) -> list[dict]:
    """OpenLineage RunEvent dicts (START, then COMPLETE, then FAIL events) for one frozen `dbt build`.

    `project_dir` holds `dbt_project.yml`; `target_dir` holds the frozen `manifest.json` and `run_results.json`
    (and `catalog.json` if present); `profiles_dir`/`target` select the profile output dbt ran with.

    Raises ValueError for bad arguments, a profile that does not match the engine or the Polaris catalog, a
    source without `external.location`, or an event that cannot be built; FileNotFoundError for missing files;
    ImportError when openlineage-dbt is not installed; openlineage's UnsupportedDbtCommand if the artifacts are
    not from `dbt build`/`run`/`test`. No message contains profile values other than names and types.
    """
    settings = _settings(engine, catalog_uri, warehouse, raw_namespace, raw_root)
    processor_class = _processor_class()
    from openlineage.client.serde import Serde  # pylint: disable=import-outside-toplevel,import-error

    processor = processor_class(
        project_dir, target_dir, settings=settings, profiles_dir=profiles_dir, target=target, producer=producer
    )
    events = [Serde.to_dict(event) for event in processor.parse().events()]
    dropped = sum(_enforce_column_lineage(event) for event in events)
    if dropped:
        _LOG.warning("dropped %d column-lineage facet(s) naming datasets outside the event inputs", dropped)
    return events
