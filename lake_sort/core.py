import concurrent.futures
from datetime import datetime, timezone
import json
import logging
import os
from pathlib import Path
import re
from typing import Any, Dict, List, Optional, Set
from uuid import uuid4

import fsspec
import pyarrow as pa
import pyarrow.csv as pc
import pyarrow.dataset as ds
import pyarrow.feather as pf
import pyarrow.ipc as pi
import pyarrow.json as pj
import pyarrow.orc as po
import pyarrow.parquet as pq

from .config import JobConfig
from .exceptions import LakeSortFileError, LakeSortParseError, LakeSortSchemaError
from .results import FileResult, RunManifest

logger = logging.getLogger(__name__)

AUTO_SOURCE_FORMAT_BY_EXTENSION: Dict[str, str] = {
    ".csv": "csv",
    ".tsv": "tsv",
    ".json": "json",
    ".jsonl": "jsonl",
    ".ndjson": "ndjson",
    ".parquet": "parquet",
    ".pq": "parquet",
    ".orc": "orc",
    ".feather": "feather",
    ".ipc": "ipc",
    ".arrow": "arrow",
}
COMPRESSION_SUFFIXES = {".gz", ".bz2", ".xz", ".zst"}
DATASET_FORMAT_FILE_EXTENSIONS = {"parquet": "parquet", "csv": "csv", "ipc": "arrow"}


class LakeSorter:
    def __init__(self, config: JobConfig):
        self.config = config

    def run(self) -> RunManifest:
        start_time = datetime.now(timezone.utc)
        source_fs, source_path = fsspec.core.url_to_fs(self.config.source.uri)
        files = self._discover_files(source_fs, source_path)

        if not files:
            end_time = datetime.now(timezone.utc)
            return RunManifest(
                job_status="completed",
                total_files=0,
                succeeded=0,
                failed=0,
                dlq_count=0,
                start_time=start_time,
                end_time=end_time,
                duration_seconds=(end_time - start_time).total_seconds(),
                files=[],
                written_partitions=[],
            )

        if self.config.max_workers == 1:
            results = [self._process_file(file_path) for file_path in files]
        else:
            results = []
            with concurrent.futures.ThreadPoolExecutor(max_workers=self.config.max_workers) as executor:
                futures = [executor.submit(self._process_file, file_path) for file_path in files]
                for future in concurrent.futures.as_completed(futures):
                    results.append(future.result())

        results.sort(key=lambda result: result.source_uri)
        succeeded = sum(1 for result in results if result.status == "success")
        failed = sum(1 for result in results if result.status == "failed")
        dlq_count = sum(1 for result in results if result.status == "dlq")

        if failed == 0 and dlq_count == 0:
            job_status = "completed"
        elif succeeded == 0:
            job_status = "failed"
        else:
            job_status = "completed_with_errors"

        written_partitions = sorted(
            {
                partition
                for result in results
                if result.status == "success"
                for partition in result.output_partitions
            }
        )

        end_time = datetime.now(timezone.utc)
        return RunManifest(
            job_status=job_status,
            total_files=len(files),
            succeeded=succeeded,
            failed=failed,
            dlq_count=dlq_count,
            start_time=start_time,
            end_time=end_time,
            duration_seconds=(end_time - start_time).total_seconds(),
            files=results,
            written_partitions=written_partitions,
        )

    def _discover_files(self, fs: fsspec.AbstractFileSystem, source_path: str) -> List[str]:
        pattern = self.config.source.pattern
        if pattern == "*":
            candidates = fs.ls(source_path, detail=False)
        else:
            candidates = fs.glob(f"{source_path.rstrip('/')}/{pattern}")
        return [file_path for file_path in candidates if not fs.isdir(file_path)]

    def _process_file(self, file_path: str) -> FileResult:
        source_fs, _ = fsspec.core.url_to_fs(self.config.source.uri)
        source_uri = self._to_uri(source_fs, file_path)
        output_partitions: List[str] = []
        rows_processed: Optional[int] = None

        try:
            table = self._read_file(source_fs, file_path)
            table = self._enforce_schema(table, source_uri)
            table = self._apply_metadata_extraction(file_path, table)
            rows_processed = table.num_rows
            output_partitions = self._write_dataset(table, file_path)
            cleanup_uri = self._cleanup_file(source_fs, file_path)
            return FileResult(
                source_uri=source_uri,
                status="success",
                rows_processed=rows_processed,
                output_partitions=output_partitions,
                cleanup_uri=cleanup_uri,
            )
        except LakeSortFileError as exc:
            if self.config.error_uri:
                try:
                    dlq_uri = self._route_to_dlq(source_fs, file_path, source_uri, exc)
                except Exception as dlq_exc:
                    return FileResult(
                        source_uri=source_uri,
                        status="failed",
                        rows_processed=rows_processed,
                        output_partitions=output_partitions,
                        error=f"{exc}; DLQ routing failed: {dlq_exc}",
                    )
                return FileResult(
                    source_uri=source_uri,
                    status="dlq",
                    rows_processed=rows_processed,
                    output_partitions=output_partitions,
                    dlq_uri=dlq_uri,
                    error=str(exc),
                )
            return FileResult(
                source_uri=source_uri,
                status="failed",
                rows_processed=rows_processed,
                output_partitions=output_partitions,
                error=str(exc),
            )
        except Exception as exc:
            return FileResult(
                source_uri=source_uri,
                status="failed",
                rows_processed=rows_processed,
                output_partitions=output_partitions,
                error=str(exc),
            )

    def _read_file(self, fs: fsspec.AbstractFileSystem, file_path: str) -> pa.Table:
        source_format = self._resolve_source_format(file_path)
        options = self.config.source.read_options

        try:
            with fs.open(file_path, "rb") as source_file:
                if source_format in {"csv", "tsv"}:
                    read_options = pc.ReadOptions(**options.get("read_options", {}))
                    parse_options_input = dict(options.get("parse_options", {}))
                    if source_format == "tsv":
                        parse_options_input.pop("delimiter", None)
                        parse_options = pc.ParseOptions(delimiter="\t", **parse_options_input)
                    else:
                        parse_options = pc.ParseOptions(**parse_options_input)
                    convert_options = pc.ConvertOptions(**options.get("convert_options", {}))
                    return pc.read_csv(
                        source_file,
                        read_options=read_options,
                        parse_options=parse_options,
                        convert_options=convert_options,
                    )
                if source_format == "parquet":
                    return pq.read_table(source_file, **options)
                if source_format in {"json", "jsonl", "ndjson"}:
                    return pj.read_json(source_file, **options)
                if source_format == "orc":
                    return po.read_table(source_file, **options)
                if source_format == "feather":
                    return pf.read_table(source_file, **options)
                if source_format in {"ipc", "arrow"}:
                    return self._read_ipc_table(source_file, options)
                raise ValueError(f"Unsupported format: {source_format}")
        except pa.ArrowException as exc:
            raise LakeSortParseError(f"Failed parsing {file_path}: {exc}") from exc
        except (ValueError, TypeError) as exc:
            raise LakeSortParseError(f"Invalid read options for {file_path}: {exc}") from exc

    def _resolve_source_format(self, file_path: str) -> str:
        configured_format = self.config.source.format
        if configured_format != "auto":
            return configured_format

        filename = os.path.basename(file_path).lower()
        suffixes = [suffix.lower() for suffix in Path(filename).suffixes]
        for suffix in reversed(suffixes):
            if suffix in COMPRESSION_SUFFIXES:
                continue
            detected = AUTO_SOURCE_FORMAT_BY_EXTENSION.get(suffix)
            if detected:
                return detected
            break
        raise LakeSortParseError(
            f"Could not infer source format for {file_path}. "
            "Provide source.format explicitly or use a recognized extension."
        )

    def _read_ipc_table(self, source_file: Any, options: Dict[str, Any]) -> pa.Table:
        try:
            return pi.open_file(source_file, **options).read_all()
        except (pa.ArrowInvalid, OSError):
            if hasattr(source_file, "seek"):
                source_file.seek(0)
            return pi.open_stream(source_file, **options).read_all()

    def _enforce_schema(self, table: pa.Table, source_uri: str) -> pa.Table:
        schema = self.config.source.source_schema
        mode = self.config.source.schema_mode
        if mode == "none" or schema is None:
            return table

        if mode == "strict":
            if table.schema != schema:
                raise LakeSortSchemaError(f"Schema mismatch for {source_uri}. Expected {schema}, got {table.schema}")
            return table

        if mode == "cast":
            missing_columns = [column for column in schema.names if column not in table.column_names]
            if missing_columns:
                raise LakeSortSchemaError(f"Schema columns missing for {source_uri}: {missing_columns}")
            try:
                casted = table.select(schema.names).cast(schema, safe=True)
            except (pa.ArrowException, ValueError, TypeError) as exc:
                raise LakeSortSchemaError(f"Failed casting schema for {source_uri}: {exc}") from exc

            casted_map = {name: casted[name] for name in schema.names}
            columns = [casted_map.get(name, table[name]) for name in table.column_names]
            return pa.table(columns, names=table.column_names)

        raise LakeSortSchemaError(f"Unsupported schema_mode: {mode}")

    def _apply_metadata_extraction(self, file_path: str, table: pa.Table) -> pa.Table:
        extractor = self.config.extract_metadata_from_filename
        if not extractor:
            return table

        filename = os.path.basename(file_path)
        match = re.search(extractor.regex, filename)
        if not match:
            logger.warning(f"Filename {filename} did not match extraction regex {extractor.regex}")
            return table

        metadata = match.groupdict()
        for column_name, column_value in metadata.items():
            if column_name not in table.column_names:
                value_array = pa.array([column_value] * table.num_rows)
                table = table.append_column(column_name, value_array)
        return table

    def _write_dataset(self, table: pa.Table, file_path: str) -> List[str]:
        destination = self.config.destination
        if destination.format == "iceberg":
            return self._write_iceberg_table(table)

        missing_columns = [column for column in destination.partition_cols if column not in table.column_names]
        if missing_columns:
            raise LakeSortSchemaError(f"Partition columns missing from data: {missing_columns}")

        partitioning = ds.partitioning(
            pa.schema([table.schema.field(column) for column in destination.partition_cols]),
            flavor="hive",
        )
        output_partitions = self._build_partition_paths(table)

        destination_uri = destination.uri
        if not destination_uri:
            raise LakeSortSchemaError("destination.uri must be provided when destination.format is not 'iceberg'")

        destination_fs, destination_path = fsspec.core.url_to_fs(destination_uri)
        filename_ext = DATASET_FORMAT_FILE_EXTENSIONS[destination.format]
        basename_template = f"{self._file_token(file_path)}-{{i}}.{filename_ext}"
        write_options = dict(destination.write_options)
        write_options.setdefault("basename_template", basename_template)
        write_options.setdefault("existing_data_behavior", "overwrite_or_ignore")

        ds.write_dataset(
            table,
            base_dir=destination_path,
            filesystem=destination_fs,
            format=destination.format,
            partitioning=partitioning,
            **write_options,
        )
        logger.info(f"Successfully wrote partitioned dataset to {destination_uri}")
        return output_partitions

    def _write_iceberg_table(self, table: pa.Table) -> List[str]:
        destination = self.config.destination
        if not destination.iceberg_table:
            raise LakeSortSchemaError("destination.iceberg_table must be provided when destination.format is 'iceberg'")

        try:
            from pyiceberg.catalog import load_catalog
            from pyiceberg.exceptions import (
                CommitFailedException,
                NamespaceAlreadyExistsError,
                NoSuchNamespaceError,
                NoSuchTableError,
                NotInstalledError,
                TableAlreadyExistsError,
                ValidationError as IcebergValidationError,
            )
        except ImportError as exc:
            raise LakeSortParseError(
                "Iceberg writes require `pyiceberg[sql-sqlite]` to be installed."
            ) from exc

        catalog_properties = dict(destination.iceberg_catalog_properties)
        if destination.iceberg_catalog_type:
            catalog_properties["type"] = destination.iceberg_catalog_type
        if destination.iceberg_catalog_uri:
            catalog_properties["uri"] = destination.iceberg_catalog_uri
        if destination.iceberg_warehouse:
            catalog_properties["warehouse"] = destination.iceberg_warehouse

        try:
            catalog = load_catalog(destination.iceberg_catalog_name, **catalog_properties)
        except (NotInstalledError, ValueError, TypeError) as exc:
            raise LakeSortParseError(
                f"Failed loading Iceberg catalog '{destination.iceberg_catalog_name}': {exc}"
            ) from exc

        identifier = self._parse_iceberg_identifier(destination.iceberg_table)
        namespace = identifier[:-1]
        if namespace:
            try:
                catalog.create_namespace(namespace)
            except NamespaceAlreadyExistsError:
                pass

        try:
            if catalog.table_exists(identifier):
                iceberg_table = catalog.load_table(identifier)
            else:
                create_options: Dict[str, Any] = {"properties": destination.iceberg_properties}
                if destination.uri:
                    create_options["location"] = destination.uri
                try:
                    iceberg_table = catalog.create_table(identifier=identifier, schema=table.schema, **create_options)
                    self._apply_iceberg_partitions(iceberg_table, destination.partition_cols)
                except TableAlreadyExistsError:
                    iceberg_table = catalog.load_table(identifier)

            snapshot_properties = dict(destination.iceberg_snapshot_properties)
            if destination.iceberg_write_mode == "append":
                iceberg_table.append(table, snapshot_properties=snapshot_properties)
            else:
                iceberg_table.dynamic_partition_overwrite(table, snapshot_properties=snapshot_properties)
            refreshed = iceberg_table.refresh()
        except (
            CommitFailedException,
            IcebergValidationError,
            NoSuchNamespaceError,
            NoSuchTableError,
            ValueError,
            TypeError,
        ) as exc:
            raise LakeSortParseError(
                f"Failed writing data to Iceberg table {destination.iceberg_table}: {exc}"
            ) from exc

        table_ref = ".".join(identifier)
        snapshot = refreshed.current_snapshot()
        if snapshot is None:
            return [f"iceberg://{destination.iceberg_catalog_name}/{table_ref}"]
        return [f"iceberg://{destination.iceberg_catalog_name}/{table_ref}@snapshot={snapshot.snapshot_id}"]

    def _apply_iceberg_partitions(self, iceberg_table: Any, partition_cols: List[str]) -> None:
        if not partition_cols:
            return

        schema = iceberg_table.schema()
        missing_columns: List[str] = []
        for column in partition_cols:
            try:
                schema.find_field(column)
            except ValueError:
                missing_columns.append(column)
        if missing_columns:
            raise LakeSortSchemaError(f"Partition columns missing from data: {missing_columns}")

        existing_partitions = {field.name for field in iceberg_table.spec().fields}
        update_spec = iceberg_table.update_spec()
        has_updates = False
        for column in partition_cols:
            if column in existing_partitions:
                continue
            update_spec.add_identity(column)
            has_updates = True
        if has_updates:
            update_spec.commit()

    def _parse_iceberg_identifier(self, table_identifier: str) -> tuple[str, ...]:
        parts = tuple(part.strip() for part in table_identifier.split(".") if part.strip())
        if len(parts) < 2:
            raise LakeSortSchemaError(
                "destination.iceberg_table must include namespace and table "
                "(e.g., 'analytics.orders')"
            )
        return parts

    def _build_partition_paths(self, table: pa.Table) -> List[str]:
        destination_uri = self.config.destination.uri
        if not destination_uri:
            raise LakeSortSchemaError("destination.uri must be provided when destination.format is not 'iceberg'")

        partition_columns = self.config.destination.partition_cols
        partition_rows = table.select(partition_columns).to_pylist()
        unique_rows: Set[str] = set()
        paths: List[str] = []

        for row in partition_rows:
            keys = []
            for column in partition_columns:
                value = row[column]
                partition_value = "__HIVE_DEFAULT_PARTITION__" if value is None else str(value)
                keys.append(f"{column}={partition_value}")
            partition_path = "/".join(keys)
            if partition_path not in unique_rows:
                unique_rows.add(partition_path)
                paths.append(f"{destination_uri.rstrip('/')}/{partition_path}")
        return sorted(paths)

    def _cleanup_file(self, fs: fsspec.AbstractFileSystem, file_path: str) -> Optional[str]:
        action = self.config.cleanup_action
        if action == "none":
            return None
        if action == "delete":
            fs.rm(file_path)
            logger.info(f"Deleted source file {file_path}")
            return None

        archive_uri = self.config.archive_uri
        archive_fs, archive_path = fsspec.core.url_to_fs(archive_uri)
        filename = os.path.basename(file_path)
        archived_filename = self._with_unique_suffix(filename)
        destination_path = f"{archive_path.rstrip('/')}/{archived_filename}"
        self._move_or_copy(fs, file_path, archive_fs, destination_path)
        archived_uri = self._to_uri(archive_fs, destination_path)
        logger.info(f"Archived source file to {archived_uri}")
        return archived_uri

    def _route_to_dlq(
        self,
        fs: fsspec.AbstractFileSystem,
        file_path: str,
        source_uri: str,
        error: Exception,
    ) -> str:
        error_uri = self.config.error_uri
        error_fs, error_path = fsspec.core.url_to_fs(error_uri)
        filename = os.path.basename(file_path)
        dlq_filename = self._with_unique_suffix(filename)
        dlq_path = f"{error_path.rstrip('/')}/{dlq_filename}"
        self._move_or_copy(fs, file_path, error_fs, dlq_path)
        dlq_uri = self._to_uri(error_fs, dlq_path)

        sidecar = {
            "source_uri": source_uri,
            "dlq_uri": dlq_uri,
            "error_type": type(error).__name__,
            "error_message": str(error),
            "failed_at": datetime.now(timezone.utc).isoformat(),
        }
        sidecar_path = f"{dlq_path}.error.json"
        with error_fs.open(sidecar_path, "w") as sidecar_file:
            json.dump(sidecar, sidecar_file)

        logger.error(f"Routed file to DLQ: {dlq_uri}. Error: {error}")
        return dlq_uri

    def _move_or_copy(
        self,
        source_fs: fsspec.AbstractFileSystem,
        source_path: str,
        destination_fs: fsspec.AbstractFileSystem,
        destination_path: str,
    ) -> None:
        destination_dir = os.path.dirname(destination_path)
        if destination_dir:
            destination_fs.makedirs(destination_dir, exist_ok=True)

        if type(source_fs) == type(destination_fs):
            try:
                source_fs.mv(source_path, destination_path)
                return
            except Exception:
                pass

        self._copy_and_delete(source_fs, source_path, destination_fs, destination_path)

    def _copy_and_delete(
        self,
        source_fs: fsspec.AbstractFileSystem,
        source_path: str,
        destination_fs: fsspec.AbstractFileSystem,
        destination_path: str,
    ) -> None:
        with source_fs.open(source_path, "rb") as source_file:
            with destination_fs.open(destination_path, "wb") as destination_file:
                while True:
                    chunk = source_file.read(1024 * 1024 * 8)
                    if not chunk:
                        break
                    destination_file.write(chunk)
        source_fs.rm(source_path)

    def _to_uri(self, fs: fsspec.AbstractFileSystem, file_path: str) -> str:
        protocol = fs.protocol[0] if isinstance(fs.protocol, tuple) else fs.protocol
        if protocol in ("file", "local", ""):
            return file_path
        return f"{protocol}://{file_path}"

    def _file_token(self, file_path: str) -> str:
        filename = os.path.basename(file_path).replace(".", "_")
        return f"{filename}-{uuid4().hex}"

    def _with_unique_suffix(self, filename: str) -> str:
        stem, extension = os.path.splitext(filename)
        timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
        return f"{stem}-{timestamp}-{uuid4().hex}{extension}"
