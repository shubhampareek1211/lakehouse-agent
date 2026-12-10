"""Ops data contracts: what code needs to know about one landed source to plant faults in it, measure their symptoms
and check a fix (agent/faults.py, agent/checker/ops_checks.py, the investigator's instruction in agent/ops.py).

  TAXI                  the NYC taxi pipeline's contract, exactly as ops was built (its config says ops: {builtin:
                        nyc_taxi}); every check name and evidence sentence is unchanged
  for_dataset(id)       the contract of a dataset (None if it has no `ops:` section)
  from_spec(ds)         a contract from a config's declarative `ops:` section (OpsSpec), e.g. bakehouse
  render_bronze / render_silver(c)   the dev pipeline files a declarative contract's dataset runs on

A declarative dataset lands Parquet files in its own folder under the sandbox volume and gets its own dev bronze and
silver datasets (published to sandbox, e.g. sandbox.bakehouse_sales). They join the one dev pipeline, which includes
every file under the dev root, so a person adds them with scripts/seed_dataset.py and no admin step. The dev-pipeline
lock (agent/checker/slow.py) already makes taxi and other datasets take turns.
"""
import re
from dataclasses import dataclass, field
from pathlib import Path

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

import config

_IDENT = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,63}")
_TYPES = {"BIGINT", "INT", "SMALLINT", "TINYINT", "DOUBLE", "FLOAT", "DECIMAL", "STRING", "BOOLEAN", "DATE",
          "TIMESTAMP"}


@dataclass(frozen=True)
class OpsContract:
    dataset_id: str
    title: str                                   # for prompts, e.g. "NYC yellow-taxi trips"
    bronze: str                                  # dev dataset names (unqualified, published to sandbox)
    silver: str
    landing: str                                 # folder of landed Parquet files (sandbox volume)
    raw_columns: tuple[str, ...]                 # columns of a landed file, as spelled there
    silver_types: dict                           # silver column (lower case) -> expected type (None: any)
    silver_to_raw: dict                          # renamed silver column -> raw lower-case name
    bronze_key: tuple[str, ...]                  # content key of one record in bronze / silver (duplicates)
    silver_key: tuple[str, ...]
    spike: tuple[str, str]                       # (raw, silver) column null_spike and bad_join_key are about
    lookup_table: str                            # fully qualified
    lookup_key: str
    lookup_cast: str                             # the raw spike column cast to this to join the lookup
    lookup_ref: str                              # how a patch must keep reading the lookup ("${zones_table}" or "")
    values: tuple[tuple[str, str], ...]          # (raw, silver) columns whose NULL rate must stay low
    drift_rename: tuple[str, str]                # schema_drift: this column renamed to that
    drift_extra: str                             # schema_drift: and this column added
    type_change: str                             # type_change: this raw column written as a string
    jitter: tuple[str, ...]                      # raw timestamps shifted so fault rows are new records
    bad_key_base: int                            # bad_join_key: ids bad_key_base .. +99 (no lookup match)
    fresh_ids: tuple[str, ...] = ()              # id columns given new values in fault rows (TAXI: none, no id)
    entity: str = "rows"                         # plural noun in evidence text
    entity_one: str = "row"
    lookup_label: str = "lookup"
    schema_label: str = "the declared columns"
    null_check: str = "ops_required_nulls"
    ref_check: str = "ops_refs_known"
    base_hint: str = ""                          # prefer a healthy landed file whose name contains this
    baseline_file: Path | None = None            # repo copy of the baseline silver file (None: rendered)
    builtin: bool = False                        # TAXI: the hand-written instruction and pipeline files
    spike_share: float = 0.30
    bad_key_share: float = 0.20
    thresholds: dict = field(default_factory=lambda: {"null_spike": 0.10, "unknown_ref": 0.05, "rescued": 0.50,
                                                      "fixed": 0.01, "retained": 0.80})

    @property
    def bronze_table(self) -> str:
        return f"{config.CATALOG}.sandbox.{self.bronze}"

    @property
    def silver_table(self) -> str:
        return f"{config.CATALOG}.sandbox.{self.silver}"

    @property
    def bronze_columns(self) -> set[str]:
        return {c.lower() for c in self.raw_columns} | {"source_file", "source_file_ts", "_rescued_data"}

    @property
    def silver_file(self) -> str:
        return f"{self.silver}.sql"

    @property
    def silver_path(self) -> str:
        return f"{config.DEV_ROOT}/silver/{self.silver_file}"

    @property
    def dev_tables(self) -> tuple[str, str]:
        return (self.bronze_table, self.silver_table)

    def baseline_silver(self) -> str:
        return self.baseline_file.read_text() if self.baseline_file else render_silver(self)

    def patch_needs(self) -> list[str]:
        return [f"${{bronze}}.{self.bronze}"] + ([self.lookup_ref] if self.lookup_ref else [])


TAXI = OpsContract(
    dataset_id="nyc_taxi", title="NYC yellow-taxi trips", bronze="yellow_trips", silver="trips",
    landing=f"/Volumes/{config.CATALOG}/sandbox/raw_dev/yellow",
    raw_columns=("VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "passenger_count", "trip_distance",
                 "RatecodeID", "store_and_fwd_flag", "PULocationID", "DOLocationID", "payment_type", "fare_amount",
                 "extra", "mta_tax", "tip_amount", "tolls_amount", "improvement_surcharge", "total_amount",
                 "congestion_surcharge", "Airport_fee"),
    silver_types={
        "vendor_id": "INT", "pickup_ts": "TIMESTAMP", "dropoff_ts": "TIMESTAMP", "pickup_date": "DATE",
        "trip_minutes": None, "passenger_count": "INT", "trip_distance": "DOUBLE", "ratecode_id": "INT",
        "store_and_fwd_flag": "STRING", "pickup_location_id": "INT", "dropoff_location_id": "INT",
        "payment_type": "INT", "fare_amount": "DOUBLE", "extra": "DOUBLE", "mta_tax": "DOUBLE", "tip_amount": "DOUBLE",
        "tolls_amount": "DOUBLE", "improvement_surcharge": "DOUBLE", "total_amount": "DOUBLE",
        "congestion_surcharge": "DOUBLE", "airport_fee": "DOUBLE", "pickup_borough": "STRING", "pickup_zone": "STRING",
        "dropoff_borough": "STRING", "dropoff_zone": "STRING", "source_file": "STRING"},
    silver_to_raw={"vendor_id": "vendorid", "pickup_ts": "tpep_pickup_datetime", "dropoff_ts": "tpep_dropoff_datetime",
                   "ratecode_id": "ratecodeid", "pickup_location_id": "pulocationid",
                   "dropoff_location_id": "dolocationid"},
    bronze_key=("VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime", "PULocationID", "DOLocationID",
                "trip_distance", "total_amount"),
    silver_key=("vendor_id", "pickup_ts", "dropoff_ts", "pickup_location_id", "dropoff_location_id", "trip_distance",
                "total_amount"),
    spike=("PULocationID", "pickup_location_id"), lookup_table=f"{config.CATALOG}.raw.taxi_zones",
    lookup_key="location_id", lookup_cast="INT", lookup_ref="${zones_table}",
    values=(("tip_amount", "tip_amount"), ("fare_amount", "fare_amount")),
    drift_rename=("tip_amount", "tip_amt"), drift_extra="cbd_congestion_fee", type_change="fare_amount",
    jitter=("tpep_pickup_datetime", "tpep_dropoff_datetime"), bad_key_base=300,
    entity="trips", entity_one="trip", lookup_label="taxi_zones", schema_label="the TLC schema",
    null_check="ops_pickup_location_nulls", ref_check="ops_zone_ids_known", base_hint="2024-01",
    baseline_file=Path(config.ROOT) / "pipelines" / "silver" / "trips.sql", builtin=True)


# --------------------------------------------------------------------------------------------- declarative contracts
class OpsSpec(BaseModel):
    """The `ops:` section of a dataset config (or {builtin: nyc_taxi})."""
    model_config = ConfigDict(extra="forbid")
    builtin: str | None = None
    landing: str = ""                            # /Volumes/{catalog}/sandbox/raw_dev/<dataset>/<entity>
    seed: dict = Field(default_factory=dict)     # {table, split_by}: how scripts/seed_dataset.py makes healthy files
    bronze: str = ""
    silver: str = ""
    columns: dict[str, str] = Field(default_factory=dict)   # landed column -> type
    key: list[str] = Field(default_factory=list)
    required: list[str] = Field(default_factory=list)       # the first one is the null_spike column
    values: list[str] = Field(default_factory=list)         # NULL rate must stay low; the first drifts/changes type
    lookup: dict = Field(default_factory=dict)              # {column, table, key}
    time: list[str] = Field(default_factory=list)
    bad_key_base: int = 9_000_000
    entity: str = "rows"
    entity_one: str = "row"

    @model_validator(mode="after")
    def _complete(self):
        if self.builtin:
            if self.builtin != "nyc_taxi":
                raise ValueError(f"unknown builtin ops contract {self.builtin!r}")
            return self
        if not (self.landing and self.bronze and self.silver and self.columns and self.key and self.required
                and self.values and self.lookup):
            raise ValueError("an ops contract needs landing, bronze, silver, columns, key, required, values, lookup")
        landing = self.landing.replace("{catalog}", config.CATALOG)
        if not landing.startswith(f"/Volumes/{config.CATALOG}/sandbox/raw_dev/") or ".." in landing:
            raise ValueError("ops.landing must be a folder under the sandbox raw_dev volume")
        for name in [self.bronze, self.silver, *self.columns, *self.time, *self.key, *self.required, *self.values,
                     self.lookup.get("column", ""), self.lookup.get("key", "")]:
            if not _IDENT.fullmatch(name):
                raise ValueError(f"'{name}' is not a plain identifier")
        for t in self.columns.values():
            if t.upper() not in _TYPES:
                raise ValueError(f"type {t!r} is not one of {sorted(_TYPES)}")
        unknown = [c for c in [*self.key, *self.required, *self.values, *self.time, self.lookup.get("column")]
                   if c not in self.columns]
        if unknown:
            raise ValueError(f"not in ops.columns: {unknown}")
        if self.bronze in ("yellow_trips", "trips") or self.silver in ("yellow_trips", "trips"):
            raise ValueError("bronze/silver names must not collide with the taxi pipeline")
        return self


def from_spec(dataset_id: str, title: str, spec: OpsSpec) -> OpsContract:
    if spec.builtin:
        return TAXI
    look = spec.lookup
    numeric = {"BIGINT", "INT", "SMALLINT", "TINYINT", "DOUBLE", "FLOAT", "DECIMAL"}
    drift = next((v for v in spec.values if spec.columns[v].upper() in numeric), spec.values[0])
    return OpsContract(
        dataset_id=dataset_id, title=title, bronze=spec.bronze, silver=spec.silver,
        landing=spec.landing.replace("{catalog}", config.CATALOG).rstrip("/"),
        raw_columns=tuple(spec.columns), silver_types={c.lower(): t.upper() for c, t in spec.columns.items()}
        | {"source_file": "STRING"}, silver_to_raw={},
        bronze_key=tuple(spec.key), silver_key=tuple(spec.key),
        spike=(spec.required[0], spec.required[0].lower()), lookup_table=look["table"].replace("{catalog}",
                                                                                                config.CATALOG),
        lookup_key=look["key"], lookup_cast=spec.columns[look["column"]].upper(), lookup_ref="",
        values=tuple((v, v.lower()) for v in spec.values),
        drift_rename=(drift, f"{drift}_v2"), drift_extra="promo_discount", type_change=drift,
        jitter=tuple(spec.time), fresh_ids=tuple(k for k in spec.key if k not in spec.time),
        bad_key_base=spec.bad_key_base, entity=spec.entity, entity_one=spec.entity_one,
        lookup_label=look["table"].rsplit(".", 1)[-1], schema_label="the declared columns")


def for_dataset(dataset_id: str | None) -> OpsContract | None:
    from agent import datasets
    ds = datasets.get(dataset_id)
    if ds.ops is None:
        return None
    return from_spec(ds.id, ds.title, OpsSpec.model_validate(ds.ops))


# --------------------------------------------------------------------------------------------- pipeline files
def render_bronze(c: OpsContract) -> str:
    return f"""-- Bronze for {c.title}: landed Parquet files, ingested incrementally with Auto Loader.
-- Generated from the ops contract in config/datasets/{c.dataset_id}.yaml (agent/ops_contract.py).
CREATE OR REFRESH STREAMING TABLE ${{bronze}}.{c.bronze}
COMMENT 'Raw {c.title} as landed (one row per landed {c.entity_one}). New columns are added automatically; values that do not fit the schema land in _rescued_data. source_file records the landed file.'
AS SELECT
  *,
  _metadata.file_name AS source_file,
  _metadata.file_modification_time AS source_file_ts
FROM STREAM read_files(
  '{c.landing}/',
  format => 'parquet',
  schemaEvolutionMode => 'addNewColumns',
  rescuedDataColumn => '_rescued_data'
);
"""


def render_silver(c: OpsContract) -> str:
    cols = ",\n".join(f"  CAST(t.{raw} AS {c.silver_types[raw.lower()]}) AS {raw}" for raw in c.raw_columns)
    checks = ",\n".join(f"  CONSTRAINT {raw.lower()}_present EXPECT ({raw} IS NOT NULL)"
                        for raw in [c.spike[0]] + [v for v, _ in c.values])
    return f"""-- Silver for {c.title}: typed, one row per {c.entity_one}, with data quality expectations (counted, not dropped).
-- Generated from the ops contract in config/datasets/{c.dataset_id}.yaml (agent/ops_contract.py).
CREATE OR REFRESH MATERIALIZED VIEW ${{silver}}.{c.silver} (
{checks}
)
COMMENT 'Typed {c.title}, one row per {c.entity_one}. {c.spike[0]} references {c.lookup_table}.{c.lookup_key}.'
AS SELECT
{cols},
  t.source_file
FROM ${{bronze}}.{c.bronze} t;
"""
