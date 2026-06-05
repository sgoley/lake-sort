from pathlib import Path

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.feather as pf
import pyarrow.parquet as pq
import pytest

from lake_sort import (
    DestinationConfig,
    JobConfig,
    LakeSorter,
    MetadataExtractionConfig,
    SourceConfig,
)


def _write_text(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def test_job_config_validation_requires_archive_uri() -> None:
    source = SourceConfig(uri="/tmp/in", format="csv")
    destination = DestinationConfig(uri="/tmp/out", partition_cols=["year"])
    with pytest.raises(ValueError):
        JobConfig(source=source, destination=destination, cleanup_action="archive")


def test_job_config_validation_requires_schema_when_mode_enabled() -> None:
    with pytest.raises(ValueError):
        JobConfig(
            source=SourceConfig(uri="/tmp/in", format="csv", schema_mode="strict"),
            destination=DestinationConfig(uri="/tmp/out", partition_cols=["year"]),
        )


def test_job_config_validation_requires_single_worker_for_iceberg() -> None:
    with pytest.raises(ValueError):
        JobConfig(
            source=SourceConfig(uri="/tmp/in", format="csv"),
            destination=DestinationConfig(
                format="iceberg",
                iceberg_table="analytics.orders",
                iceberg_catalog_type="sql",
                iceberg_catalog_uri="sqlite:///:memory:",
                iceberg_warehouse="/tmp/warehouse",
            ),
            max_workers=2,
        )


def test_manifest_success_with_metadata_partitioning(tmp_path: Path) -> None:
    dropzone = tmp_path / "dropzone"
    lake = tmp_path / "lake"
    _write_text(
        dropzone / "latest_file_20260605.csv",
        "order_id,amount\n1,10.5\n2,19.2\n",
    )

    config = JobConfig(
        source=SourceConfig(
            uri=str(dropzone),
            format="csv",
            pattern="latest_file_*.csv",
        ),
        destination=DestinationConfig(
            uri=str(lake),
            format="parquet",
            partition_cols=["year", "month", "day"],
        ),
        extract_metadata_from_filename=MetadataExtractionConfig(
            regex=r"latest_file_(?P<year>\d{4})(?P<month>\d{2})(?P<day>\d{2})\.csv"
        ),
        cleanup_action="none",
    )

    manifest = LakeSorter(config).run()

    assert manifest.job_status == "completed"
    assert manifest.succeeded == 1
    assert manifest.failed == 0
    assert manifest.dlq_count == 0
    assert manifest.total_files == 1
    assert len(manifest.written_partitions) == 1
    assert manifest.written_partitions[0].endswith("year=2026/month=06/day=05")

    partition_files = list((lake / "year=2026" / "month=06" / "day=05").glob("*.parquet"))
    assert len(partition_files) == 1
    output_table = pq.read_table(partition_files[0])
    assert output_table.num_rows == 2
    assert {"order_id", "amount", "year", "month", "day"}.issubset(set(output_table.column_names))


def test_dlq_routing_on_parse_error(tmp_path: Path) -> None:
    dropzone = tmp_path / "dropzone"
    lake = tmp_path / "lake"
    errors = tmp_path / "errors"
    _write_text(dropzone / "bad.json", '{"broken":')

    config = JobConfig(
        source=SourceConfig(uri=str(dropzone), format="json", pattern="*.json"),
        destination=DestinationConfig(uri=str(lake), partition_cols=["year"]),
        cleanup_action="none",
        error_uri=str(errors),
    )

    manifest = LakeSorter(config).run()

    assert manifest.total_files == 1
    assert manifest.succeeded == 0
    assert manifest.dlq_count == 1
    assert manifest.files[0].status == "dlq"
    assert manifest.files[0].dlq_uri is not None
    assert not any(lake.rglob("*.parquet"))
    assert not any(dropzone.glob("*.json"))
    assert any(errors.glob("*.json"))
    assert any(errors.glob("*.error.json"))


def test_schema_strict_routes_to_dlq(tmp_path: Path) -> None:
    dropzone = tmp_path / "dropzone"
    lake = tmp_path / "lake"
    errors = tmp_path / "errors"
    _write_text(dropzone / "orders.csv", "order_id\n1\n2\n")

    config = JobConfig(
        source=SourceConfig(
            uri=str(dropzone),
            format="csv",
            schema=pa.schema(
                [
                    pa.field("order_id", pa.int64()),
                    pa.field("amount", pa.float64()),
                ]
            ),
            schema_mode="strict",
        ),
        destination=DestinationConfig(uri=str(lake), partition_cols=["order_id"]),
        cleanup_action="none",
        error_uri=str(errors),
    )

    manifest = LakeSorter(config).run()

    assert manifest.dlq_count == 1
    assert manifest.succeeded == 0
    assert any(errors.glob("*.csv"))
    assert not any(lake.rglob("*.parquet"))


def test_schema_cast_writes_casted_types(tmp_path: Path) -> None:
    dropzone = tmp_path / "dropzone"
    lake = tmp_path / "lake"
    _write_text(dropzone / "orders.csv", "order_id,amount,year\n1,10.5,2026\n2,11.0,2026\n")

    config = JobConfig(
        source=SourceConfig(
            uri=str(dropzone),
            format="csv",
            schema=pa.schema(
                [
                    pa.field("order_id", pa.int32()),
                    pa.field("amount", pa.float32()),
                ]
            ),
            schema_mode="cast",
        ),
        destination=DestinationConfig(uri=str(lake), partition_cols=["year"]),
        cleanup_action="none",
    )

    manifest = LakeSorter(config).run()

    assert manifest.job_status == "completed"
    table = ds.dataset(str(lake), format="parquet", partitioning="hive").to_table()
    assert table.schema.field("order_id").type == pa.int32()
    assert table.schema.field("amount").type == pa.float32()


def test_cleanup_delete_and_archive(tmp_path: Path) -> None:
    dropzone_delete = tmp_path / "dropzone_delete"
    lake_delete = tmp_path / "lake_delete"
    _write_text(dropzone_delete / "daily.csv", "year,value\n2026,1\n")

    delete_config = JobConfig(
        source=SourceConfig(uri=str(dropzone_delete), format="csv"),
        destination=DestinationConfig(uri=str(lake_delete), partition_cols=["year"]),
        cleanup_action="delete",
    )
    delete_manifest = LakeSorter(delete_config).run()
    assert delete_manifest.succeeded == 1
    assert not any(dropzone_delete.glob("*.csv"))

    dropzone_archive = tmp_path / "dropzone_archive"
    lake_archive = tmp_path / "lake_archive"
    archive_dir = tmp_path / "archive"
    _write_text(dropzone_archive / "daily.csv", "year,value\n2026,1\n")

    archive_config = JobConfig(
        source=SourceConfig(uri=str(dropzone_archive), format="csv"),
        destination=DestinationConfig(uri=str(lake_archive), partition_cols=["year"]),
        cleanup_action="archive",
        archive_uri=str(archive_dir),
    )
    archive_manifest = LakeSorter(archive_config).run()
    assert archive_manifest.succeeded == 1
    assert not any(dropzone_archive.glob("*.csv"))
    assert any(archive_dir.glob("*.csv"))


def test_concurrency_same_partition_preserves_rows(tmp_path: Path) -> None:
    dropzone = tmp_path / "dropzone"
    lake = tmp_path / "lake"
    rows_per_file = 5
    files = 6

    for file_index in range(files):
        content_lines = ["id,value"]
        for row_index in range(rows_per_file):
            content_lines.append(f"{file_index * 100 + row_index},{row_index}")
        _write_text(
            dropzone / f"latest_file_20260605_{file_index}.csv",
            "\n".join(content_lines) + "\n",
        )

    config = JobConfig(
        source=SourceConfig(
            uri=str(dropzone),
            format="csv",
            pattern="latest_file_*.csv",
        ),
        destination=DestinationConfig(
            uri=str(lake),
            format="parquet",
            partition_cols=["year", "month", "day"],
        ),
        extract_metadata_from_filename=MetadataExtractionConfig(
            regex=r"latest_file_(?P<year>\d{4})(?P<month>\d{2})(?P<day>\d{2})_\d+\.csv"
        ),
        cleanup_action="none",
        max_workers=4,
    )

    manifest = LakeSorter(config).run()

    assert manifest.job_status == "completed"
    assert manifest.succeeded == files
    assert len(manifest.written_partitions) == 1

    output_table = ds.dataset(str(lake), format="parquet", partitioning="hive").to_table()
    assert output_table.num_rows == rows_per_file * files


def test_auto_format_detects_ndjson_and_writes_ipc(tmp_path: Path) -> None:
    dropzone = tmp_path / "dropzone"
    lake = tmp_path / "lake"
    _write_text(
        dropzone / "events.ndjson",
        '{"year":2026,"value":10}\n{"year":2026,"value":11}\n',
    )

    config = JobConfig(
        source=SourceConfig(
            uri=str(dropzone),
            format="auto",
            pattern="*.ndjson",
        ),
        destination=DestinationConfig(
            uri=str(lake),
            format="ipc",
            partition_cols=["year"],
        ),
        cleanup_action="none",
    )

    manifest = LakeSorter(config).run()

    assert manifest.job_status == "completed"
    assert manifest.succeeded == 1
    output_table = ds.dataset(str(lake), format="ipc", partitioning="hive").to_table()
    assert output_table.num_rows == 2
    assert {"year", "value"} == set(output_table.column_names)
    assert list((lake / "year=2026").glob("*.arrow"))


def test_feather_source_reads_successfully(tmp_path: Path) -> None:
    dropzone = tmp_path / "dropzone"
    lake = tmp_path / "lake"
    dropzone.mkdir(parents=True, exist_ok=True)

    source_table = pa.table(
        {
            "year": pa.array([2026, 2026], type=pa.int16()),
            "metric": pa.array([1.25, 2.75], type=pa.float32()),
        }
    )
    pf.write_feather(source_table, dropzone / "metrics.feather")

    config = JobConfig(
        source=SourceConfig(uri=str(dropzone), format="feather", pattern="*.feather"),
        destination=DestinationConfig(uri=str(lake), format="parquet", partition_cols=["year"]),
        cleanup_action="none",
    )

    manifest = LakeSorter(config).run()

    assert manifest.job_status == "completed"
    assert manifest.succeeded == 1
    output_table = ds.dataset(str(lake), format="parquet", partitioning="hive").to_table()
    assert output_table.num_rows == 2
    assert output_table.schema.field("metric").type == pa.float32()


def test_iceberg_sql_catalog_write(tmp_path: Path) -> None:
    pytest.importorskip("pyiceberg")

    dropzone = tmp_path / "dropzone"
    warehouse = tmp_path / "warehouse"
    _write_text(dropzone / "orders.csv", "year,order_id,amount\n2026,1,10.5\n2026,2,11.0\n")

    catalog_uri = f"sqlite:///{tmp_path / 'catalog.db'}"
    config = JobConfig(
        source=SourceConfig(uri=str(dropzone), format="csv", pattern="*.csv"),
        destination=DestinationConfig(
            format="iceberg",
            uri=str(warehouse / "analytics" / "orders"),
            partition_cols=["year"],
            iceberg_catalog_name="local",
            iceberg_catalog_type="sql",
            iceberg_catalog_uri=catalog_uri,
            iceberg_warehouse=str(warehouse),
            iceberg_table="analytics.orders",
            iceberg_properties={"format-version": "2"},
        ),
        cleanup_action="none",
    )

    manifest = LakeSorter(config).run()

    assert manifest.job_status == "completed"
    assert manifest.succeeded == 1
    assert manifest.failed == 0
    assert manifest.written_partitions
    assert manifest.written_partitions[0].startswith("iceberg://local/analytics.orders@snapshot=")

    from pyiceberg.catalog import load_catalog

    catalog = load_catalog("local", type="sql", uri=catalog_uri, warehouse=str(warehouse))
    table = catalog.load_table(("analytics", "orders"))
    output_table = table.scan().to_arrow()
    partition_names = [field.name for field in table.spec().fields]

    assert output_table.num_rows == 2
    assert {"year", "order_id", "amount"}.issubset(set(output_table.column_names))
    assert "year" in partition_names
