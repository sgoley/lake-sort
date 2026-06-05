# Product Requirements Document: Data Lake Sorter (`lake-sort`)

## Problem Statement

Data ingestion into a data lake usually requires repetitive, error-prone boilerplate. Data Engineers frequently write custom scripts to read files from a dropzone, parse various formats (CSV, JSON, Parquet), extract essential metadata that is often trapped in filenames, partition the data for query optimization, and safely clean up the original file. Modern data orchestrators (Airflow, Dagster, Prefect) lack a unified, configuration-driven, and headless Python utility to handle this natively without resorting to heavy CLI wrappers or rebuilding the same I/O logic for every pipeline. 

Additionally, pipeline fragility is a common issue: a single malformed file can crash a batch job, and inefficient processing logic often pulls unnecessary bytes into Python worker memory when cloud-native operations should be used.

## Solution

`lake-sort` is a headless Python utility providing a strictly-typed, filesystem-agnostic, PyArrow-powered engine. It abstracts I/O, format conversion, metadata extraction, and Hive-partitioning into a single composable `LakeSorter` class designed to seamlessly drop into `@task` or `@op` decorators. 

It improves on naive ingestion scripts by leveraging `pydantic` for strict configuration validation, `fsspec` for cloud-agnostic storage interactions (utilizing server-side copies where applicable to avoid data egress), and PyArrow for highly optimized memory-mapped reads and Parquet dataset generation. Moving forward, the utility will incorporate concurrency, schema enforcement, dead-letter queuing, and manifest generation to be fully production-ready for enterprise environments.

## User Stories

1. As a Data Engineer, I want to configure ingestion jobs using strict Pydantic models, so that configuration errors fail fast before any processing begins.
2. As a Data Engineer, I want to read data seamlessly from various cloud storage providers (S3, GCS, Azure, Local) using a single URI scheme, so that I don't have to write provider-specific API logic.
3. As a Data Engineer, I want to automatically convert CSV/JSON dropzone files into Hive-partitioned Parquet datasets, so that downstream analytics queries are highly optimized.
4. As a Data Engineer, I want to extract missing partition data (e.g., year, month, day) from filenames using regex, so that I can partition data correctly even when those columns are absent from the file contents.
5. As a Data Operations Manager, I want original files to be automatically deleted or archived via native server-side cloud copies, so that the dropzone doesn't bloat and data doesn't unnecessarily travel through the Python worker memory during cleanup.
6. As a Data Engineer, I want corrupt, mismatched, or unparseable files to be automatically routed to a Dead Letter Queue (DLQ), so that the entire pipeline doesn't crash on a single bad file.
7. As an Infrastructure Admin, I want the utility to process multiple independent files concurrently, so that I can maximize network throughput and minimize total ingestion time.
8. As a Data Quality Analyst, I want the utility to optionally enforce strict PyArrow schemas on incoming files, so that schema drift is caught and quarantined before polluting the curated data lake.
9. As an Analytics Engineer, I want the utility to return a manifest/dictionary of all successfully written partitions, so that I can easily trigger downstream metadata syncing tasks (e.g., `MSCK REPAIR TABLE` or an AWS Glue Crawler).

## Key Production Enhancements

To make this a truly bulletproof, production-ready utility for Airflow/Dagster, the following four enhancements are critical:

1. **Dead Letter Queue (DLQ) / Error Handling**
   * **The Problem:** If 99 files process successfully, but 1 file has corrupted JSON, the pipeline crashes. The bad file stays in the dropzone, breaking the pipeline on the next run.
   * **The Fix:** Add an `error_uri` to the config. If PyArrow fails to parse a file, move it to the `error_uri` so the rest of the ingestion can proceed, and data engineers can inspect the broken file later.

2. **Concurrency / Parallel Processing**
   * **The Problem:** Right now, if the dropzone has 1,000 files, it loops through them one by one.
   * **The Fix:** Wrap the `_process_file` loop in a `concurrent.futures.ThreadPoolExecutor` so PyArrow can download and partition 10 or 20 files simultaneously.

3. **Schema Enforcement**
   * **The Problem:** What if yesterday's CSV had an email column, but today's CSV dropped it?
   * **The Fix:** Allow passing an optional PyArrow Schema to `SourceConfig`. If the file doesn't match the schema, send it to the DLQ instead of corrupting the data lake with mismatched Parquet files.

4. **Manifest / Result Output**
   * **The Problem:** Orchestrators often need to know exactly what was written so they can trigger a downstream task (like `MSCK REPAIR TABLE` in Athena or calling Glue/Databricks to register the new partitions).
   * **The Fix:** Have `LakeSorter.run()` return a dictionary/JSON of exactly which files were written and to which partitions.

## Implementation Decisions

- **Core Frameworks:** The logic will be orchestrated in the `LakeSorter` class, relying on `fsspec` for I/O and `pyarrow` for in-memory processing and dataset writing.
- **Strict Configuration:** Uses `pydantic` to define and validate contracts like `JobConfig`, `SourceConfig`, and `DestinationConfig`. 
- **Metadata Injection:** PyArrow's `append_column` will be used to inject regex-extracted filename variables into the in-memory Table before dataset partitioning.
- **Cleanup Strategy:** We will utilize `fsspec.mv()` or native cloud backend operations for the archive step to leverage server-side copies (e.g., AWS S3 `CopyObject`) wherever possible, ensuring data gravity is respected.
- **Packaging:** Managed via `uv` and `pyproject.toml` (using the `hatchling` backend). No legacy `requirements.txt`.
- **Concurrency (Upcoming):** Wrap the `_process_file` execution block in a `concurrent.futures.ThreadPoolExecutor` to handle high volumes of files in the dropzone simultaneously.
- **DLQ implementation (Upcoming):** Add an `error_uri` to the configuration. A `try/except` block at the file-processing level will catch `pyarrow` parsing errors or schema mismatches and move the offending file to the `error_uri`.
- **Schema Enforcement (Upcoming):** Update `SourceConfig` to accept an optional `pyarrow.Schema`. During the `_read_file` phase, data will be cast/validated against this schema; failures trigger DLQ routing.
- **Manifest Generation (Upcoming):** `LakeSorter.run()` will aggregate success states and return a structured JSON-like Python dictionary mapping the source files to their generated output partitions.

## Testing Decisions

- **Test Quality:** Good tests will validate external behavior: given a set of input files and a specific configuration, does the output exactly match the expected partition structure, file format, and manifest output?
- **Seams:** We will use local file paths (e.g., `pytest` temporary directories) to simulate cloud storage. Since `fsspec` abstracts the file system, testing against the local backend will provide near 1:1 confidence for S3/GCS operations without requiring actual network calls or cloud credentials.
- **Target Modules:** We will specifically test:
  - Configuration validation (Pydantic boundaries).
  - File parsing across all supported formats (CSV, TSV, JSON, Parquet).
  - Regex metadata extraction.
  - Hive partitioning outputs.
  - Dead Letter Queue routing on mocked corrupted files.
  - Concurrency safety (ensuring no race conditions when writing partitions).

## Out of Scope

- **CLI Application:** This is strictly a headless utility intended for import into orchestrator tasks. Creating a `click` or `argparse` CLI wrapper is explicitly out of scope.
- **Complex Data Transformations:** The tool handles structural sorting, format conversion, and partitioning. Arbitrary column mapping, joins, aggregations, or complex business logic transformations are out of scope.
- **Catalog Integration:** While the tool outputs a manifest, directly interacting with external data catalogs (Hive Metastore, Databricks Unity Catalog, AWS Glue) is out of scope. Orchestrators should use the returned manifest to trigger those downstream updates.

## Further Notes

- By acknowledging "Data Gravity", the application design ensures that network egress and memory usage only occur when absolutely necessary (e.g., reading data for transformation). Cleanup and archive operations should implicitly respect cloud-native limits.
