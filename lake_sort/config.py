from typing import Any, Dict, List, Literal, Optional
import pyarrow as pa
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

SourceFormat = Literal[
    "auto",
    "csv",
    "parquet",
    "json",
    "jsonl",
    "ndjson",
    "tsv",
    "orc",
    "feather",
    "ipc",
    "arrow",
]
DestinationFormat = Literal["parquet", "csv", "ipc", "iceberg"]
IcebergCatalogType = Literal["rest", "hive", "glue", "dynamodb", "sql", "in-memory", "bigquery"]
IcebergWriteMode = Literal["append", "dynamic_partition_overwrite"]

class SourceConfig(BaseModel):
    model_config = ConfigDict(arbitrary_types_allowed=True, populate_by_name=True)

    uri: str = Field(..., description="URI of the dropzone (e.g., s3://my-bucket/dropzone, or /local/path)")
    format: SourceFormat = Field(
        ...,
        description=(
            "Expected file format. Use 'auto' to detect from extension. "
            "Supported: csv, tsv, json/jsonl/ndjson, parquet, orc, feather, ipc/arrow."
        ),
    )
    pattern: str = Field("*", description="Glob pattern for files to process")
    read_options: Dict[str, Any] = Field(default_factory=dict, description="Additional kwargs to pass to the reader (e.g., delimiter for CSV)")
    source_schema: Optional[pa.Schema] = Field(
        None,
        alias="schema",
        description="Optional expected source schema.",
    )
    schema_mode: Literal["none", "strict", "cast"] = Field(
        "none",
        description="Schema validation mode: none (skip), strict (exact match), cast (attempt casts).",
    )

class DestinationConfig(BaseModel):
    uri: Optional[str] = Field(
        None,
        description="Base URI for writes (required for parquet/csv/ipc, optional override for iceberg table location)",
    )
    format: DestinationFormat = Field(
        "parquet",
        description="Output format: parquet, csv, ipc, or iceberg",
    )
    partition_cols: List[str] = Field(
        default_factory=list,
        description="List of columns to partition by (e.g., ['year', 'month', 'day'])",
    )
    write_options: Dict[str, Any] = Field(default_factory=dict, description="Additional kwargs for writing (e.g., compression)")
    iceberg_catalog_name: str = Field("default", description="Iceberg catalog name passed to pyiceberg.load_catalog")
    iceberg_catalog_type: Optional[IcebergCatalogType] = Field(
        None,
        description="Optional explicit Iceberg catalog type (rest, hive, glue, dynamodb, sql, in-memory, bigquery)",
    )
    iceberg_catalog_uri: Optional[str] = Field(
        None,
        description="Optional Iceberg catalog URI (for catalogs that require one, e.g., SQL/REST/Hive)",
    )
    iceberg_warehouse: Optional[str] = Field(
        None,
        description="Optional warehouse location for Iceberg catalog-backed tables",
    )
    iceberg_table: Optional[str] = Field(
        None,
        description="Fully qualified Iceberg table identifier (e.g., analytics.orders)",
    )
    iceberg_properties: Dict[str, str] = Field(
        default_factory=dict,
        description="Table properties used when creating an Iceberg table",
    )
    iceberg_snapshot_properties: Dict[str, str] = Field(
        default_factory=dict,
        description="Snapshot properties attached to each Iceberg write commit",
    )
    iceberg_write_mode: IcebergWriteMode = Field(
        "append",
        description="Iceberg write behavior: append or dynamic_partition_overwrite",
    )
    iceberg_catalog_properties: Dict[str, str] = Field(
        default_factory=dict,
        description="Additional keyword properties forwarded to pyiceberg.load_catalog",
    )

    @model_validator(mode="after")
    def validate_destination_options(self):
        if self.format == "iceberg":
            if not self.iceberg_table:
                raise ValueError("destination.iceberg_table must be provided when destination.format is 'iceberg'")
            return self

        if not self.uri:
            raise ValueError("destination.uri must be provided when destination.format is not 'iceberg'")
        if not self.partition_cols:
            raise ValueError("destination.partition_cols must be provided when destination.format is not 'iceberg'")
        return self

class MetadataExtractionConfig(BaseModel):
    regex: str = Field(..., description="Regex pattern with named groups to extract partition values from filename")
    
    @field_validator('regex')
    @classmethod
    def check_named_groups(cls, v: str) -> str:
        if "(?P<" not in v:
            raise ValueError("Regex must contain named groups (e.g., '(?P<year>\\d{4})') that match partition_cols")
        return v

class JobConfig(BaseModel):
    source: SourceConfig
    destination: DestinationConfig
    extract_metadata_from_filename: Optional[MetadataExtractionConfig] = Field(
        None, 
        description="Provide this if partition columns need to be parsed from the filename rather than the file contents."
    )
    cleanup_action: Literal["delete", "archive", "none"] = Field(
        "delete", 
        description="What to do with the source file after successful processing"
    )
    archive_uri: Optional[str] = Field(
        None, 
        description="Where to move the file if cleanup_action is 'archive'"
    )
    error_uri: Optional[str] = Field(
        None,
        description="Where to move failed files (dead-letter queue).",
    )
    max_workers: int = Field(
        1,
        ge=1,
        description="Number of files to process in parallel. 1 means sequential processing.",
    )

    @model_validator(mode="after")
    def validate_cross_field_options(self):
        if self.cleanup_action == "archive" and not self.archive_uri:
            raise ValueError("archive_uri must be provided if cleanup_action is 'archive'")
        if self.source.schema_mode != "none" and self.source.source_schema is None:
            raise ValueError("source.schema must be provided when source.schema_mode is not 'none'")
        if self.destination.format == "iceberg" and self.max_workers != 1:
            raise ValueError("max_workers must be 1 when destination.format is 'iceberg'")
        return self
