# Data Lake Sorter (`lake-sort`)

A headless Python utility designed for seamless integration into data orchestrators (Airflow, Prefect, Dagster). It automates the process of ingesting flat files from a dropzone, optionally deriving metadata from filenames, and writing them out into an optimized layout in your data lake or Iceberg catalog.

## Features

- **Format Agnostic**: Reads CSV, TSV, JSON/JSONL/NDJSON, Parquet, ORC, Feather, and Arrow IPC. `source.format="auto"` can infer format from filename extension.
- **Configurable Partitioning**: Extract partition structures directly from the data columns, or fallback to extracting them from filenames using regex (perfect for `latest_file_YYYYMMDD.csv` patterns).
- **Lake Optimized**: Writes natively partitioned datasets (Hive flavor e.g., `year=2026/month=06/day=05`) in Parquet/CSV/IPC, or writes directly to Iceberg catalog tables.
- **Filesystem Agnostic**: Powered by `fsspec`, supporting `s3://`, `gcs://`, `abfs://`, or local paths transparently.
- **Type Validated Config**: Uses `pydantic` to ensure configuration contracts are strictly enforced before processing begins.
- **Dead-Letter Queue (DLQ)**: Failed files can be moved to an `error_uri` with sidecar error metadata.
- **Optional Schema Enforcement**: Validate input with `schema_mode="strict"` or cast with `schema_mode="cast"`.
- **Concurrent Processing**: Process files in parallel with `max_workers` (Iceberg destination currently requires `max_workers=1` for commit safety).
- **Structured Manifest Output**: `run()` returns a `RunManifest` object with per-file status and written partitions.
- **Headless & Composable**: No CLI overhead required. It exposes a simple Python API built specifically for `@task` or `@op` decorators.

## Installation

This project is packaged with `pyproject.toml` and designed to be managed using `uv`.

```bash
# Install the package and dependencies
uv pip install -e .
```

*(Note: Depending on your cloud provider, you may need additional `fsspec` backends like `s3fs`, `gcsfs`, or `adlfs`)*

## Quick Start (Airflow / Prefect / Dagster)

The sorter expects a `JobConfig` object that dictates the source, destination, and rules.

```python
import pyarrow as pa
from lake_sort import LakeSorter, JobConfig, SourceConfig, DestinationConfig, MetadataExtractionConfig

# Define your ingestion job
config = JobConfig(
    source=SourceConfig(
        uri="s3://my-company-dropzone/inbound/sales",
        format="csv",
        pattern="latest_file_*.csv",
        schema=pa.schema(
            [
                pa.field("order_id", pa.int64()),
                pa.field("amount", pa.float64()),
            ]
        ),
        schema_mode="cast",
    ),
    destination=DestinationConfig(
        uri="s3://company-data-lake/curated/sales_data",
        format="parquet",
        partition_cols=["year", "month", "day"]
    ),
    # Extract missing partition data from the filename!
    extract_metadata_from_filename=MetadataExtractionConfig(
        regex=r"latest_file_(?P<year>\d{4})(?P<month>\d{2})(?P<day>\d{2})\.csv"
    ),
    cleanup_action="delete",  # Removes source after success
    error_uri="s3://my-company-dropzone/errors/sales",
    max_workers=8,
)

# Run and consume manifest
manifest = LakeSorter(config).run()
print(manifest.model_dump(mode="json"))
```

## Iceberg Catalog Destination

```python
from lake_sort import LakeSorter, JobConfig, SourceConfig, DestinationConfig

config = JobConfig(
    source=SourceConfig(
        uri="/tmp/dropzone",
        format="auto",
        pattern="*.csv",
    ),
    destination=DestinationConfig(
        format="iceberg",
        partition_cols=["year"],  # optional identity partitions when table is created
        iceberg_table="analytics.orders",
        iceberg_catalog_name="local",
        iceberg_catalog_type="sql",
        iceberg_catalog_uri="sqlite:////tmp/iceberg-catalog.db",
        iceberg_warehouse="/tmp/iceberg-warehouse",
        iceberg_write_mode="append",
    ),
    max_workers=1,
    cleanup_action="none",
)

manifest = LakeSorter(config).run()
print(manifest.written_partitions)
```

## How It Works

1. **Discovery**: Scans the `SourceConfig.uri` for files matching `pattern`.
2. **Reading**: Loads the file into memory as a PyArrow Table (chunking available for large files by passing pyarrow read_options).
3. **Schema Validation/Casting (Optional)**: Enforces or casts table schema using `SourceConfig.schema` and `schema_mode`.
4. **Metadata Extraction**: If configured, applies the `MetadataExtractionConfig` regex to the filename. Any extracted named groups (e.g., `(?P<year>\d{4})`) are appended to the PyArrow Table as new columns.
5. **Write**: Uses PyArrow Dataset API for parquet/csv/ipc hive-style writes, or commits records into an Iceberg table via `pyiceberg` when `destination.format="iceberg"`.
6. **Cleanup**: Deletes or archives source file after successful processing.
7. **DLQ on File Errors**: Parse/schema/partition failures route files to `error_uri` when configured.
8. **Manifest**: Returns `RunManifest` with summary counts, per-file statuses, and `written_partitions`.
