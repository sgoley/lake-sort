## User

Please review [@PRD.md](file:///Users/admin/Storage/Git/data/lake-sort/PRD.md) and make suggestions on implementation and next steps for this project. Put together a comprehensive plan for all planned features.

## Assistant

I’ll review the tagged PRD and turn it into implementation guidance plus a full feature plan.

**Tool Call: Viewing /Users/admin/Storage/Git/data/lake-sort/PRD.md**
Status: Completed

```json
{
  "content": "1. # Product Requirements Document: Data Lake Sorter (`lake-sort`)\n2. \n3. ## Problem Statement\n4. \n5. Data ingestion into a data lake usually requires repetitive, error-prone boilerplate. Data Engineers frequently write custom scripts to read files from a dropzone, parse various formats (CSV, JSON, Parquet), extract essential metadata that is often trapped in filenames, partition the data for query optimization, and safely clean up the original file. Modern data orchestrators (Airflow, Dagster, Prefect) lack a unified, configuration-driven, and headless Python utility to handle this natively without resorting to heavy CLI wrappers or rebuilding the same I/O logic for every pipeline. \n6. \n7. Additionally, pipeline fragility is a common issue: a single malformed file can crash a batch job, and inefficient processing logic often pulls unnecessary bytes into Python worker memory when cloud-native operations should be used.\n8. \n9. ## Solution\n10. \n11. `lake-sort` is a headless Python utility providing a strictly-typed, filesystem-agnostic, PyArrow-powered engine. It abstracts I/O, format conversion, metadata extraction, and Hive-partitioning into a single composable `LakeSorter` class designed to seamlessly drop into `@task` or `@op` decorators. \n12. \n13. It improves on naive ingestion scripts by leveraging `pydantic` for strict configuration validation, `fsspec` for cloud-agnostic storage interactions (utilizing server-side copies where applicable to avoid data egress), and PyArrow for highly optimized memory-mapped reads and Parquet dataset generation. Moving forward, the utility will incorporate concurrency, schema enforcement, dead-letter queuing, and manifest generation to be fully production-ready for enterprise environments.\n14. \n15. ## User Stories\n16. \n17. 1. As a Data Engineer, I want to configure ingestion jobs using strict Pydantic models, so that configuration errors fail fast before any processing begins.\n18. 2. As a Data Engineer, I want to read data seamlessly from various cloud storage providers (S3, GCS, Azure, Local) using a single URI scheme, so that I don't have to write provider-specific API logic.\n19. 3. As a Data Engineer, I want to automatically convert CSV/JSON dropzone files into Hive-partitioned Parquet datasets, so that downstream analytics queries are highly optimized.\n20. 4. As a Data Engineer, I want to extract missing partition data (e.g., year, month, day) from filenames using regex, so that I can partition data correctly even when those columns are absent from the file contents.\n21. 5. As a Data Operations Manager, I want original files to be automatically deleted or archived via native server-side cloud copies, so that the dropzone doesn't bloat and data doesn't unnecessarily travel through the Python worker memory during cleanup.\n22. 6. As a Data Engineer, I want corrupt, mismatched, or unparseable files to be automatically routed to a Dead Letter Queue (DLQ), so that the entire pipeline doesn't crash on a single bad file.\n23. 7. As an Infrastructure Admin, I want the utility to process multiple independent files concurrently, so that I can maximize network throughput and minimize total ingestion time.\n24. 8. As a Data Quality Analyst, I want the utility to optionally enforce strict PyArrow schemas on incoming files, so that schema drift is caught and quarantined before polluting the curated data lake.\n25. 9. As an Analytics Engineer, I want the utility to return a manifest/dictionary of all successfully written partitions, so that I can easily trigger downstream metadata syncing tasks (e.g., `MSCK REPAIR TABLE` or an AWS Glue Crawler).\n26. \n27. ## Key Production Enhancements\n28. \n29. To make this a truly bulletproof, production-ready utility for Airflow/Dagster, the following four enhancements are critical:\n30. \n31. 1. **Dead Letter Queue (DLQ) / Error Handling**\n32.    * **The Problem:** If 99 files process successfully, but 1 file has corrupted JSON, the pipeline crashes. The bad file stays in the dropzone, breaking the pipeline on the next run.\n33.    * **The Fix:** Add an `error_uri` to the config. If PyArrow fails to parse a file, move it to the `error_uri` so the rest of the ingestion can proceed, and data engineers can inspect the broken file later.\n34. \n35. 2. **Concurrency / Parallel Processing**\n36.    * **The Problem:** Right now, if the dropzone has 1,000 files, it loops through them one by one.\n37.    * **The Fix:** Wrap the `_process_file` loop in a `concurrent.futures.ThreadPoolExecutor` so PyArrow can download and partition 10 or 20 files simultaneously.\n38. \n39. 3. **Schema Enforcement**\n40.    * **The Problem:** What if yesterday's CSV had an email column, but today's CSV dropped it?\n41.    * **The Fix:** Allow passing an optional PyArrow Schema to `SourceConfig`. If the file doesn't match the schema, send it to the DLQ instead of corrupting the data lake with mismatched Parquet files.\n42. \n43. 4. **Manifest / Result Output**\n44.    * **The Problem:** Orchestrators often need to know exactly what was written so they can trigger a downstream task (like `MSCK REPAIR TABLE` in Athena or calling Glue/Databricks to register the new partitions).\n45.    * **The Fix:** Have `LakeSorter.run()` return a dictionary/JSON of exactly which files were written and to which partitions.\n46. \n47. ## Implementation Decisions\n48. \n49. - **Core Frameworks:** The logic will be orchestrated in the `LakeSorter` class, relying on `fsspec` for I/O and `pyarrow` for in-memory processing and dataset writing.\n50. - **Strict Configuration:** Uses `pydantic` to define and validate contracts like `JobConfig`, `SourceConfig`, and `DestinationConfig`. \n51. - **Metadata Injection:** PyArrow's `append_column` will be used to inject regex-extracted filename variables into the in-memory Table before dataset partitioning.\n52. - **Cleanup Strategy:** We will utilize `fsspec.mv()` or native cloud backend operations for the archive step to leverage server-side copies (e.g., AWS S3 `CopyObject`) wherever possible, ensuring data gravity is respected.\n53. - **Packaging:** Managed via `uv` and `pyproject.toml` (using the `hatchling` backend). No legacy `requirements.txt`.\n54. - **Concurrency (Upcoming):** Wrap the `_process_file` execution block in a `concurrent.futures.ThreadPoolExecutor` to handle high volumes of files in the dropzone simultaneously.\n55. - **DLQ implementation (Upcoming):** Add an `error_uri` to the configuration. A `try/except` block at the file-processing level will catch `pyarrow` parsing errors or schema mismatches and move the offending file to the `error_uri`.\n56. - **Schema Enforcement (Upcoming):** Update `SourceConfig` to accept an optional `pyarrow.Schema`. During the `_read_file` phase, data will be cast/validated against this schema; failures trigger DLQ routing.\n57. - **Manifest Generation (Upcoming):** `LakeSorter.run()` will aggregate success states and return a structured JSON-like Python dictionary mapping the source files to their generated output partitions.\n58. \n59. ## Testing Decisions\n60. \n61. - **Test Quality:** Good tests will validate external behavior: given a set of input files and a specific configuration, does the output exactly match the expected partition structure, file format, and manifest output?\n62. - **Seams:** We will use local file paths (e.g., `pytest` temporary directories) to simulate cloud storage. Since `fsspec` abstracts the file system, testing against the local backend will provide near 1:1 confidence for S3/GCS operations without requiring actual network calls or cloud credentials.\n63. - **Target Modules:** We will specifically test:\n64.   - Configuration validation (Pydantic boundaries).\n65.   - File parsing across all supported formats (CSV, TSV, JSON, Parquet).\n66.   - Regex metadata extraction.\n67.   - Hive partitioning outputs.\n68.   - Dead Letter Queue routing on mocked corrupted files.\n69.   - Concurrency safety (ensuring no race conditions when writing partitions).\n70. \n71. ## Out of Scope\n72. \n73. - **CLI Application:** This is strictly a headless utility intended for import into orchestrator tasks. Creating a `click` or `argparse` CLI wrapper is explicitly out of scope.\n74. - **Complex Data Transformations:** The tool handles structural sorting, format conversion, and partitioning. Arbitrary column mapping, joins, aggregations, or complex business logic transformations are out of scope.\n75. - **Catalog Integration:** While the tool outputs a manifest, directly interacting with external data catalogs (Hive Metastore, Databricks Unity Catalog, AWS Glue) is out of scope. Orchestrators should use the returned manifest to trigger those downstream updates.\n76. \n77. ## Further Notes\n78. \n79. - By acknowledging \"Data Gravity\", the application design ensures that network egress and memory usage only occur when absolutely necessary (e.g., reading data for transformation). Cleanup and archive operations should implicitly respect cloud-native limits.\n80. ",
  "detailedContent": "\ndiff --git a/Users/admin/Storage/Git/data/lake-sort/PRD.md b/Users/admin/Storage/Git/data/lake-sort/PRD.md\nindex 0000000..0000000 100644\n--- a/Users/admin/Storage/Git/data/lake-sort/PRD.md\n+++ b/Users/admin/Storage/Git/data/lake-sort/PRD.md\n@@ -1,80 +1,80 @@\n # Product Requirements Document: Data Lake Sorter (`lake-sort`)\n \n ## Problem Statement\n \n Data ingestion into a data lake usually requires repetitive, error-prone boilerplate. Data Engineers frequently write custom scripts to read files from a dropzone, parse various formats (CSV, JSON, Parquet), extract essential metadata that is often trapped in filenames, partition the data for query optimization, and safely clean up the original file. Modern data orchestrators (Airflow, Dagster, Prefect) lack a unified, configuration-driven, and headless Python utility to handle this natively without resorting to heavy CLI wrappers or rebuilding the same I/O logic for every pipeline. \n \n Additionally, pipeline fragility is a common issue: a single malformed file can crash a batch job, and inefficient processing logic often pulls unnecessary bytes into Python worker memory when cloud-native operations should be used.\n \n ## Solution\n \n `lake-sort` is a headless Python utility providing a strictly-typed, filesystem-agnostic, PyArrow-powered engine. It abstracts I/O, format conversion, metadata extraction, and Hive-partitioning into a single composable `LakeSorter` class designed to seamlessly drop into `@task` or `@op` decorators. \n \n It improves on naive ingestion scripts by leveraging `pydantic` for strict configuration validation, `fsspec` for cloud-agnostic storage interactions (utilizing server-side copies where applicable to avoid data egress), and PyArrow for highly optimized memory-mapped reads and Parquet dataset generation. Moving forward, the utility will incorporate concurrency, schema enforcement, dead-letter queuing, and manifest generation to be fully production-ready for enterprise environments.\n \n ## User Stories\n \n 1. As a Data Engineer, I want to configure ingestion jobs using strict Pydantic models, so that configuration errors fail fast before any processing begins.\n 2. As a Data Engineer, I want to read data seamlessly from various cloud storage providers (S3, GCS, Azure, Local) using a single URI scheme, so that I don't have to write provider-specific API logic.\n 3. As a Data Engineer, I want to automatically convert CSV/JSON dropzone files into Hive-partitioned Parquet datasets, so that downstream analytics queries are highly optimized.\n 4. As a Data Engineer, I want to extract missing partition data (e.g., year, month, day) from filenames using regex, so that I can partition data correctly even when those columns are absent from the file contents.\n 5. As a Data Operations Manager, I want original files to be automatically deleted or archived via native server-side cloud copies, so that the dropzone doesn't bloat and data doesn't unnecessarily travel through the Python worker memory during cleanup.\n 6. As a Data Engineer, I want corrupt, mismatched, or unparseable files to be automatically routed to a Dead Letter Queue (DLQ), so that the entire pipeline doesn't crash on a single bad file.\n 7. As an Infrastructure Admin, I want the utility to process multiple independent files concurrently, so that I can maximize network throughput and minimize total ingestion time.\n 8. As a Data Quality Analyst, I want the utility to optionally enforce strict PyArrow schemas on incoming files, so that schema drift is caught and quarantined before polluting the curated data lake.\n 9. As an Analytics Engineer, I want the utility to return a manifest/dictionary of all successfully written partitions, so that I can easily trigger downstream metadata syncing tasks (e.g., `MSCK REPAIR TABLE` or an AWS Glue Crawler).\n \n ## Key Production Enhancements\n \n To make this a truly bulletproof, production-ready utility for Airflow/Dagster, the following four enhancements are critical:\n \n 1. **Dead Letter Queue (DLQ) / Error Handling**\n    * **The Problem:** If 99 files process successfully, but 1 file has corrupted JSON, the pipeline crashes. The bad file stays in the dropzone, breaking the pipeline on the next run.\n    * **The Fix:** Add an `error_uri` to the config. If PyArrow fails to parse a file, move it to the `error_uri` so the rest of the ingestion can proceed, and data engineers can inspect the broken file later.\n \n 2. **Concurrency / Parallel Processing**\n    * **The Problem:** Right now, if the dropzone has 1,000 files, it loops through them one by one.\n    * **The Fix:** Wrap the `_process_file` loop in a `concurrent.futures.ThreadPoolExecutor` so PyArrow can download and partition 10 or 20 files simultaneously.\n \n 3. **Schema Enforcement**\n    * **The Problem:** What if yesterday's CSV had an email column, but today's CSV dropped it?\n    * **The Fix:** Allow passing an optional PyArrow Schema to `SourceConfig`. If the file doesn't match the schema, send it to the DLQ instead of corrupting the data lake with mismatched Parquet files.\n \n 4. **Manifest / Result Output**\n    * **The Problem:** Orchestrators often need to know exactly what was written so they can trigger a downstream task (like `MSCK REPAIR TABLE` in Athena or calling Glue/Databricks to register the new partitions).\n    * **The Fix:** Have `LakeSorter.run()` return a dictionary/JSON of exactly which files were written and to which partitions.\n \n ## Implementation Decisions\n \n - **Core Frameworks:** The logic will be orchestrated in the `LakeSorter` class, relying on `fsspec` for I/O and `pyarrow` for in-memory processing and dataset writing.\n - **Strict Configuration:** Uses `pydantic` to define and validate contracts like `JobConfig`, `SourceConfig`, and `DestinationConfig`. \n - **Metadata Injection:** PyArrow's `append_column` will be used to inject regex-extracted filename variables into the in-memory Table before dataset partitioning.\n - **Cleanup Strategy:** We will utilize `fsspec.mv()` or native cloud backend operations for the archive step to leverage server-side copies (e.g., AWS S3 `CopyObject`) wherever possible, ensuring data gravity is respected.\n - **Packaging:** Managed via `uv` and `pyproject.toml` (using the `hatchling` backend). No legacy `requirements.txt`.\n - **Concurrency (Upcoming):** Wrap the `_process_file` execution block in a `concurrent.futures.ThreadPoolExecutor` to handle high volumes of files in the dropzone simultaneously.\n - **DLQ implementation (Upcoming):** Add an `error_uri` to the configuration. A `try/except` block at the file-processing level will catch `pyarrow` parsing errors or schema mismatches and move the offending file to the `error_uri`.\n - **Schema Enforcement (Upcoming):** Update `SourceConfig` to accept an optional `pyarrow.Schema`. During the `_read_file` phase, data will be cast/validated against this schema; failures trigger DLQ routing.\n - **Manifest Generation (Upcoming):** `LakeSorter.run()` will aggregate success states and return a structured JSON-like Python dictionary mapping the source files to their generated output partitions.\n \n ## Testing Decisions\n \n - **Test Quality:** Good tests will validate external behavior: given a set of input files and a specific configuration, does the output exactly match the expected partition structure, file format, and manifest output?\n - **Seams:** We will use local file paths (e.g., `pytest` temporary directories) to simulate cloud storage. Since `fsspec` abstracts the file system, testing against the local backend will provide near 1:1 confidence for S3/GCS operations without requiring actual network calls or cloud credentials.\n - **Target Modules:** We will specifically test:\n   - Configuration validation (Pydantic boundaries).\n   - File parsing across all supported formats (CSV, TSV, JSON, Parquet).\n   - Regex metadata extraction.\n   - Hive partitioning outputs.\n   - Dead Letter Queue routing on mocked corrupted files.\n   - Concurrency safety (ensuring no race conditions when writing partitions).\n \n ## Out of Scope\n \n - **CLI Application:** This is strictly a headless utility intended for import into orchestrator tasks. Creating a `click` or `argparse` CLI wrapper is explicitly out of scope.\n - **Complex Data Transformations:** The tool handles structural sorting, format conversion, and partitioning. Arbitrary column mapping, joins, aggregations, or complex business logic transformations are out of scope.\n - **Catalog Integration:** While the tool outputs a manifest, directly interacting with external data catalogs (Hive Metastore, Databricks Unity Catalog, AWS Glue) is out of scope. Orchestrators should use the returned manifest to trigger those downstream updates.\n \n ## Further Notes\n \n - By acknowledging \"Data Gravity\", the application design ensures that network egress and memory usage only occur when absolutely necessary (e.g., reading data for transformation). Cleanup and archive operations should implicitly respect cloud-native limits.\n \n"
}
```

## Assistant

I’ll also inspect the project layout so the plan reflects what exists, not just the PRD.

**Tool Call: Finding files matching **/***
Status: Completed

/Users/admin/Storage/Git/data/lake-sort/lake_sort/__pycache__/__init__.cpython-314.pyc
/Users/admin/Storage/Git/data/lake-sort/lake_sort/__pycache__/core.cpython-314.pyc
/Users/admin/Storage/Git/data/lake-sort/lake_sort/__pycache__/config.cpython-314.pyc
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py
/Users/admin/Storage/Git/data/lake-sort/lake_sort/__init__.py
/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py
/Users/admin/Storage/Git/data/lake-sort/example.py
/Users/admin/Storage/Git/data/lake-sort/README.md
/Users/admin/Storage/Git/data/lake-sort/pyproject.toml
/Users/admin/Storage/Git/data/lake-sort/PRD.md

**Tool Call: Searching for 'class LakeSorter|JobConfig|...'**
Status: Completed

/Users/admin/Storage/Git/data/lake-sort/example.py:4:    JobConfig, 
/Users/admin/Storage/Git/data/lake-sort/example.py:5:    SourceConfig, 
/Users/admin/Storage/Git/data/lake-sort/example.py:6:    DestinationConfig, 
/Users/admin/Storage/Git/data/lake-sort/example.py:18:    config = JobConfig(
/Users/admin/Storage/Git/data/lake-sort/example.py:19:        source=SourceConfig(
/Users/admin/Storage/Git/data/lake-sort/example.py:24:        destination=DestinationConfig(
/Users/admin/Storage/Git/data/lake-sort/lake_sort/__init__.py:1:from .config import JobConfig, SourceConfig, DestinationConfig, MetadataExtractionConfig
/Users/admin/Storage/Git/data/lake-sort/lake_sort/__init__.py:5:    "JobConfig",
/Users/admin/Storage/Git/data/lake-sort/lake_sort/__init__.py:6:    "SourceConfig", 
/Users/admin/Storage/Git/data/lake-sort/lake_sort/__init__.py:7:    "DestinationConfig",
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:6:import pyarrow as pa
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:7:import pyarrow.dataset as ds
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:8:import pyarrow.csv as pc
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:9:import pyarrow.parquet as pq
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:10:import pyarrow.json as pj
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:11:import fsspec
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:13:from .config import JobConfig
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:17:class LakeSorter:
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:18:    def __init__(self, config: JobConfig):
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:25:        fs, path = fsspec.core.url_to_fs(source.uri)
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:55:    def _process_file(self, fs: fsspec.AbstractFileSystem, file_path: str):
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:65:    def _read_file(self, fs: fsspec.AbstractFileSystem, file_path: str) -> pa.Table:
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:130:        dest_fs, dest_path = fsspec.core.url_to_fs(dest.uri)
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:143:    def _cleanup_file(self, fs: fsspec.AbstractFileSystem, file_path: str):
/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py:152:            archive_fs, archive_path = fsspec.core.url_to_fs(archive_uri)
/Users/admin/Storage/Git/data/lake-sort/README.md:10:- **Filesystem Agnostic**: Powered by `fsspec`, supporting `s3://`, `gcs://`, `abfs://`, or local paths transparently.
/Users/admin/Storage/Git/data/lake-sort/README.md:11:- **Type Validated Config**: Uses `pydantic` to ensure configuration contracts are strictly enforced before processing begins.
/Users/admin/Storage/Git/data/lake-sort/README.md:23:*(Note: Depending on your cloud provider, you may need additional `fsspec` backends like `s3fs`, `gcsfs`, or `adlfs`)*
/Users/admin/Storage/Git/data/lake-sort/README.md:27:The sorter expects a `JobConfig` object that dictates the source, destination, and rules.
/Users/admin/Storage/Git/data/lake-sort/README.md:30:from lake_sort import LakeSorter, JobConfig, SourceConfig, DestinationConfig, MetadataExtractionConfig
/Users/admin/Storage/Git/data/lake-sort/README.md:33:config = JobConfig(
/Users/admin/Storage/Git/data/lake-sort/README.md:34:    source=SourceConfig(
/Users/admin/Storage/Git/data/lake-sort/README.md:39:    destination=DestinationConfig(
/Users/admin/Storage/Git/data/lake-sort/README.md:57:1. **Discovery**: Scans the `SourceConfig.uri` for files matching `pattern`.
/Users/admin/Storage/Git/data/lake-sort/README.md:58:2. **Reading**: Loads the file into memory as a PyArrow Table (chunking available for large files by passing pyarrow read_options).
/Users/admin/Storage/Git/data/lake-sort/README.md:60:4. **Partitioning**: Uses PyArrow Dataset API to physically partition the data into folders based on `DestinationConfig.partition_cols`.
/Users/admin/Storage/Git/data/lake-sort/PRD.md:13:It improves on naive ingestion scripts by leveraging `pydantic` for strict configuration validation, `fsspec` for cloud-agnostic storage interactions (utilizing server-side copies where applicable to avoid data egress), and PyArrow for highly optimized memory-mapped reads and Parquet dataset generation. Moving forward, the utility will incorporate concurrency, schema enforcement, dead-letter queuing, and manifest generation to be fully production-ready for enterprise environments.
/Users/admin/Storage/Git/data/lake-sort/PRD.md:41:   * **The Fix:** Allow passing an optional PyArrow Schema to `SourceConfig`. If the file doesn't match the schema, send it to the DLQ instead of corrupting the data lake with mismatched Parquet files.
/Users/admin/Storage/Git/data/lake-sort/PRD.md:49:- **Core Frameworks:** The logic will be orchestrated in the `LakeSorter` class, relying on `fsspec` for I/O and `pyarrow` for in-memory processing and dataset writing.
/Users/admin/Storage/Git/data/lake-sort/PRD.md:50:- **Strict Configuration:** Uses `pydantic` to define and validate contracts like `JobConfig`, `SourceConfig`, and `DestinationConfig`. 
/Users/admin/Storage/Git/data/lake-sort/PRD.md:52:- **Cleanup Strategy:** We will utilize `fsspec.mv()` or native cloud backend operations for the archive step to leverage server-side copies (e.g., AWS S3 `CopyObject`) wherever possible, ensuring data gravity is respected.
/Users/admin/Storage/Git/data/lake-sort/PRD.md:55:- **DLQ implementation (Upcoming):** Add an `error_uri` to the configuration. A `try/except` block at the file-processing level will catch `pyarrow` parsing errors or schema mismatches and move the offending file to the `error_uri`.
/Users/admin/Storage/Git/data/lake-sort/PRD.md:56:- **Schema Enforcement (Upcoming):** Update `SourceConfig` to accept an optional `pyarrow.Schema`. During the `_read_file` phase, data will be cast/validated against this schema; failures trigger DLQ routing.
/Users/admin/Storage/Git/data/lake-sort/PRD.md:62:- **Seams:** We will use local file paths (e.g., `pytest` temporary directories) to simulate cloud storage. Since `fsspec` abstracts the file system, testing against the local backend will provide near 1:1 confidence for S3/GCS operations without requiring actual network calls or cloud credentials.
/Users/admin/Storage/Git/data/lake-sort/pyproject.toml:8:    "pyarrow>=14.0.0",
/Users/admin/Storage/Git/data/lake-sort/pyproject.toml:9:    "fsspec>=2023.10.0",
/Users/admin/Storage/Git/data/lake-sort/pyproject.toml:11:    "pydantic>=2.5.0",
/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py:2:from pydantic import BaseModel, Field, field_validator
/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py:5:class SourceConfig(BaseModel):
/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py:11:class DestinationConfig(BaseModel):
/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py:27:class JobConfig(BaseModel):
/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py:28:    source: SourceConfig
/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py:29:    destination: DestinationConfig

## Assistant

I found an existing minimal implementation, so I’ll compare the PRD against the code and docs before drafting the plan.

**Tool Call: Viewing .../Storage/Git/data/lake-sort/lake_sort/config.py**
Status: Completed

```json
{
  "content": "1. from typing import List, Optional, Dict, Literal\n2. from pydantic import BaseModel, Field, field_validator\n3. import re\n4. \n5. class SourceConfig(BaseModel):\n6.     uri: str = Field(..., description=\"URI of the dropzone (e.g., s3://my-bucket/dropzone, or /local/path)\")\n7.     format: Literal[\"csv\", \"parquet\", \"json\", \"tsv\"] = Field(..., description=\"Expected file format\")\n8.     pattern: str = Field(\"*\", description=\"Glob pattern for files to process\")\n9.     read_options: Dict = Field(default_factory=dict, description=\"Additional kwargs to pass to the reader (e.g., delimiter for CSV)\")\n10. \n11. class DestinationConfig(BaseModel):\n12.     uri: str = Field(..., description=\"Base URI for the partitioned data lake\")\n13.     format: Literal[\"parquet\", \"csv\"] = Field(\"parquet\", description=\"Output file format (parquet highly recommended for lakes)\")\n14.     partition_cols: List[str] = Field(..., description=\"List of columns to partition by (e.g., ['year', 'month', 'day'])\")\n15.     write_options: Dict = Field(default_factory=dict, description=\"Additional kwargs for writing (e.g., compression)\")\n16. \n17. class MetadataExtractionConfig(BaseModel):\n18.     regex: str = Field(..., description=\"Regex pattern with named groups to extract partition values from filename\")\n19.     \n20.     @field_validator('regex')\n21.     @classmethod\n22.     def check_named_groups(cls, v: str) -> str:\n23.         if \"(?P<\" not in v:\n24.             raise ValueError(\"Regex must contain named groups (e.g., '(?P<year>\\\\d{4})') that match partition_cols\")\n25.         return v\n26. \n27. class JobConfig(BaseModel):\n28.     source: SourceConfig\n29.     destination: DestinationConfig\n30.     extract_metadata_from_filename: Optional[MetadataExtractionConfig] = Field(\n31.         None, \n32.         description=\"Provide this if partition columns need to be parsed from the filename rather than the file contents.\"\n33.     )\n34.     cleanup_action: Literal[\"delete\", \"archive\", \"none\"] = Field(\n35.         \"delete\", \n36.         description=\"What to do with the source file after successful processing\"\n37.     )\n38.     archive_uri: Optional[str] = Field(\n39.         None, \n40.         description=\"Where to move the file if cleanup_action is 'archive'\"\n41.     )\n42. \n43.     @field_validator('archive_uri')\n44.     @classmethod\n45.     def require_archive_uri(cls, v: Optional[str], info) -> Optional[str]:\n46.         if info.data.get('cleanup_action') == 'archive' and not v:\n47.             raise ValueError(\"archive_uri must be provided if cleanup_action is 'archive'\")\n48.         return v\n49. ",
  "detailedContent": "\ndiff --git a/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py b/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py\nindex 0000000..0000000 100644\n--- a/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py\n+++ b/Users/admin/Storage/Git/data/lake-sort/lake_sort/config.py\n@@ -1,49 +1,49 @@\n from typing import List, Optional, Dict, Literal\n from pydantic import BaseModel, Field, field_validator\n import re\n \n class SourceConfig(BaseModel):\n     uri: str = Field(..., description=\"URI of the dropzone (e.g., s3://my-bucket/dropzone, or /local/path)\")\n     format: Literal[\"csv\", \"parquet\", \"json\", \"tsv\"] = Field(..., description=\"Expected file format\")\n     pattern: str = Field(\"*\", description=\"Glob pattern for files to process\")\n     read_options: Dict = Field(default_factory=dict, description=\"Additional kwargs to pass to the reader (e.g., delimiter for CSV)\")\n \n class DestinationConfig(BaseModel):\n     uri: str = Field(..., description=\"Base URI for the partitioned data lake\")\n     format: Literal[\"parquet\", \"csv\"] = Field(\"parquet\", description=\"Output file format (parquet highly recommended for lakes)\")\n     partition_cols: List[str] = Field(..., description=\"List of columns to partition by (e.g., ['year', 'month', 'day'])\")\n     write_options: Dict = Field(default_factory=dict, description=\"Additional kwargs for writing (e.g., compression)\")\n \n class MetadataExtractionConfig(BaseModel):\n     regex: str = Field(..., description=\"Regex pattern with named groups to extract partition values from filename\")\n     \n     @field_validator('regex')\n     @classmethod\n     def check_named_groups(cls, v: str) -> str:\n         if \"(?P<\" not in v:\n             raise ValueError(\"Regex must contain named groups (e.g., '(?P<year>\\\\d{4})') that match partition_cols\")\n         return v\n \n class JobConfig(BaseModel):\n     source: SourceConfig\n     destination: DestinationConfig\n     extract_metadata_from_filename: Optional[MetadataExtractionConfig] = Field(\n         None, \n         description=\"Provide this if partition columns need to be parsed from the filename rather than the file contents.\"\n     )\n     cleanup_action: Literal[\"delete\", \"archive\", \"none\"] = Field(\n         \"delete\", \n         description=\"What to do with the source file after successful processing\"\n     )\n     archive_uri: Optional[str] = Field(\n         None, \n         description=\"Where to move the file if cleanup_action is 'archive'\"\n     )\n \n     @field_validator('archive_uri')\n     @classmethod\n     def require_archive_uri(cls, v: Optional[str], info) -> Optional[str]:\n         if info.data.get('cleanup_action') == 'archive' and not v:\n             raise ValueError(\"archive_uri must be provided if cleanup_action is 'archive'\")\n         return v\n \n"
}
```

**Tool Call: Viewing ...in/Storage/Git/data/lake-sort/lake_sort/core.py**
Status: Completed

```json
{
  "content": "1. import logging\n2. import re\n3. import os\n4. from typing import List, Dict, Any, Optional\n5. \n6. import pyarrow as pa\n7. import pyarrow.dataset as ds\n8. import pyarrow.csv as pc\n9. import pyarrow.parquet as pq\n10. import pyarrow.json as pj\n11. import fsspec\n12. \n13. from .config import JobConfig\n14. \n15. logger = logging.getLogger(__name__)\n16. \n17. class LakeSorter:\n18.     def __init__(self, config: JobConfig):\n19.         self.config = config\n20.         \n21.     def run(self):\n22.         source = self.config.source\n23.         \n24.         # Determine protocol and get filesystem\n25.         fs, path = fsspec.core.url_to_fs(source.uri)\n26.         \n27.         # Find files matching the pattern\n28.         search_path = f\"{path.rstrip('/')}/{source.pattern}\"\n29.         if source.pattern == \"*\":\n30.             # Just get all files if no specific pattern\n31.             files = fs.ls(path, detail=False)\n32.         else:\n33.             files = fs.glob(search_path)\n34.             \n35.         if not files:\n36.             logger.info(f\"No files found in {source.uri} matching {source.pattern}\")\n37.             return\n38.             \n39.         for file_path in files:\n40.             # We only want files, not directories\n41.             if fs.isdir(file_path):\n42.                 continue\n43.                 \n44.             full_uri = f\"{fs.protocol}://{file_path}\" if isinstance(fs.protocol, str) else file_path\n45.             if isinstance(fs.protocol, tuple):\n46.                 full_uri = f\"{fs.protocol[0]}://{file_path}\"\n47.                 \n48.             logger.info(f\"Processing file: {full_uri}\")\n49.             try:\n50.                 self._process_file(fs, file_path)\n51.                 self._cleanup_file(fs, file_path)\n52.             except Exception as e:\n53.                 logger.error(f\"Error processing {full_uri}: {e}\")\n54.                 \n55.     def _process_file(self, fs: fsspec.AbstractFileSystem, file_path: str):\n56.         # 1. Read file into PyArrow Table\n57.         table = self._read_file(fs, file_path)\n58.         \n59.         # 2. Append metadata if needed\n60.         table = self._apply_metadata_extraction(file_path, table)\n61.         \n62.         # 3. Write partitioned dataset\n63.         self._write_dataset(table)\n64.         \n65.     def _read_file(self, fs: fsspec.AbstractFileSystem, file_path: str) -> pa.Table:\n66.         source_format = self.config.source.format\n67.         options = self.config.source.read_options\n68.         \n69.         with fs.open(file_path, 'rb') as f:\n70.             if source_format == \"csv\":\n71.                 read_options = pc.ReadOptions(**options.get('read_options', {}))\n72.                 parse_options = pc.ParseOptions(**options.get('parse_options', {}))\n73.                 convert_options = pc.ConvertOptions(**options.get('convert_options', {}))\n74.                 \n75.                 table = pc.read_csv(f, read_options=read_options, parse_options=parse_options, convert_options=convert_options)\n76.             elif source_format == \"tsv\":\n77.                 parse_options = pc.ParseOptions(delimiter=\"\\t\", **options.get('parse_options', {}))\n78.                 read_options = pc.ReadOptions(**options.get('read_options', {}))\n79.                 convert_options = pc.ConvertOptions(**options.get('convert_options', {}))\n80.                 table = pc.read_csv(f, read_options=read_options, parse_options=parse_options, convert_options=convert_options)\n81.             elif source_format == \"parquet\":\n82.                 table = pq.read_table(f, **options)\n83.             elif source_format == \"json\":\n84.                 table = pj.read_json(f, **options)\n85.             else:\n86.                 raise ValueError(f\"Unsupported format: {source_format}\")\n87.                 \n88.         return table\n89.         \n90.     def _apply_metadata_extraction(self, file_path: str, table: pa.Table) -> pa.Table:\n91.         extractor = self.config.extract_metadata_from_filename\n92.         if not extractor:\n93.             return table\n94.             \n95.         filename = os.path.basename(file_path)\n96.         match = re.search(extractor.regex, filename)\n97.         \n98.         if not match:\n99.             logger.warning(f\"Filename {filename} did not match extraction regex {extractor.regex}\")\n100.             return table\n101.             \n102.         metadata = match.groupdict()\n103.         \n104.         # Append columns to the table\n105.         for col_name, col_value in metadata.items():\n106.             if col_name not in table.column_names:\n107.                 # Create an array of the same length as the table\n108.                 value_array = pa.array([col_value] * table.num_rows)\n109.                 table = table.append_column(col_name, value_array)\n110.                 \n111.         return table\n112.         \n113.     def _write_dataset(self, table: pa.Table):\n114.         dest = self.config.destination\n115.         \n116.         # Ensure partition columns exist in the table before attempting to partition\n117.         missing_cols = [col for col in dest.partition_cols if col not in table.column_names]\n118.         if missing_cols:\n119.              raise ValueError(f\"Partition columns missing from data: {missing_cols}\")\n120. \n121.         # Partitioning scheme setup\n122.         # We need to know the types. If they were added by regex, they are strings.\n123.         # If they were in the data, they might be other types.\n124.         # ds.partitioning can infer from schema if we just pass the column names\n125.         partitioning = ds.partitioning(\n126.             pa.schema([table.schema.field(col) for col in dest.partition_cols]),\n127.             flavor=\"hive\"\n128.         )\n129.         \n130.         dest_fs, dest_path = fsspec.core.url_to_fs(dest.uri)\n131.         \n132.         ds.write_dataset(\n133.             table,\n134.             base_dir=dest_path,\n135.             filesystem=dest_fs,\n136.             format=dest.format,\n137.             partitioning=partitioning,\n138.             existing_data_behavior=\"overwrite_or_ignore\",\n139.             **dest.write_options\n140.         )\n141.         logger.info(f\"Successfully wrote partitioned dataset to {dest.uri}\")\n142.         \n143.     def _cleanup_file(self, fs: fsspec.AbstractFileSystem, file_path: str):\n144.         action = self.config.cleanup_action\n145.         if action == \"none\":\n146.             return\n147.         elif action == \"delete\":\n148.             fs.rm(file_path)\n149.             logger.info(f\"Deleted source file {file_path}\")\n150.         elif action == \"archive\":\n151.             archive_uri = self.config.archive_uri\n152.             archive_fs, archive_path = fsspec.core.url_to_fs(archive_uri)\n153.             \n154.             filename = os.path.basename(file_path)\n155.             dest_archive_path = f\"{archive_path.rstrip('/')}/{filename}\"\n156.             \n157.             # Use appropriate move/copy\n158.             if type(fs) == type(archive_fs):\n159.                  try:\n160.                      fs.mv(file_path, dest_archive_path)\n161.                  except Exception:\n162.                      # Fallback to copy/delete if mv fails (e.g. across buckets)\n163.                      self._copy_and_delete(fs, file_path, archive_fs, dest_archive_path)\n164.             else:\n165.                  self._copy_and_delete(fs, file_path, archive_fs, dest_archive_path)\n166.                  \n167.             logger.info(f\"Archived source file to {archive_uri}/{filename}\")\n168. \n169.     def _copy_and_delete(self, fs, src_path, dest_fs, dest_path):\n170.          with fs.open(src_path, 'rb') as f_in:\n171.              with dest_fs.open(dest_path, 'wb') as f_out:\n172.                  # Read in chunks to avoid memory issues for very large files\n173.                  while True:\n174.                      chunk = f_in.read(1024 * 1024 * 8) # 8MB chunks\n175.                      if not chunk:\n176.                          break\n177.                      f_out.write(chunk)\n178.          fs.rm(src_path)\n179. ",
  "detailedContent": "\ndiff --git a/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py b/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py\nindex 0000000..0000000 100644\n--- a/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py\n+++ b/Users/admin/Storage/Git/data/lake-sort/lake_sort/core.py\n@@ -1,179 +1,179 @@\n import logging\n import re\n import os\n from typing import List, Dict, Any, Optional\n \n import pyarrow as pa\n import pyarrow.dataset as ds\n import pyarrow.csv as pc\n import pyarrow.parquet as pq\n import pyarrow.json as pj\n import fsspec\n \n from .config import JobConfig\n \n logger = logging.getLogger(__name__)\n \n class LakeSorter:\n     def __init__(self, config: JobConfig):\n         self.config = config\n         \n     def run(self):\n         source = self.config.source\n         \n         # Determine protocol and get filesystem\n         fs, path = fsspec.core.url_to_fs(source.uri)\n         \n         # Find files matching the pattern\n         search_path = f\"{path.rstrip('/')}/{source.pattern}\"\n         if source.pattern == \"*\":\n             # Just get all files if no specific pattern\n             files = fs.ls(path, detail=False)\n         else:\n             files = fs.glob(search_path)\n             \n         if not files:\n             logger.info(f\"No files found in {source.uri} matching {source.pattern}\")\n             return\n             \n         for file_path in files:\n             # We only want files, not directories\n             if fs.isdir(file_path):\n                 continue\n                 \n             full_uri = f\"{fs.protocol}://{file_path}\" if isinstance(fs.protocol, str) else file_path\n             if isinstance(fs.protocol, tuple):\n                 full_uri = f\"{fs.protocol[0]}://{file_path}\"\n                 \n             logger.info(f\"Processing file: {full_uri}\")\n             try:\n                 self._process_file(fs, file_path)\n                 self._cleanup_file(fs, file_path)\n             except Exception as e:\n                 logger.error(f\"Error processing {full_uri}: {e}\")\n                 \n     def _process_file(self, fs: fsspec.AbstractFileSystem, file_path: str):\n         # 1. Read file into PyArrow Table\n         table = self._read_file(fs, file_path)\n         \n         # 2. Append metadata if needed\n         table = self._apply_metadata_extraction(file_path, table)\n         \n         # 3. Write partitioned dataset\n         self._write_dataset(table)\n         \n     def _read_file(self, fs: fsspec.AbstractFileSystem, file_path: str) -> pa.Table:\n         source_format = self.config.source.format\n         options = self.config.source.read_options\n         \n         with fs.open(file_path, 'rb') as f:\n             if source_format == \"csv\":\n                 read_options = pc.ReadOptions(**options.get('read_options', {}))\n                 parse_options = pc.ParseOptions(**options.get('parse_options', {}))\n                 convert_options = pc.ConvertOptions(**options.get('convert_options', {}))\n                 \n                 table = pc.read_csv(f, read_options=read_options, parse_options=parse_options, convert_options=convert_options)\n             elif source_format == \"tsv\":\n                 parse_options = pc.ParseOptions(delimiter=\"\\t\", **options.get('parse_options', {}))\n                 read_options = pc.ReadOptions(**options.get('read_options', {}))\n                 convert_options = pc.ConvertOptions(**options.get('convert_options', {}))\n                 table = pc.read_csv(f, read_options=read_options, parse_options=parse_options, convert_options=convert_options)\n             elif source_format == \"parquet\":\n                 table = pq.read_table(f, **options)\n             elif source_format == \"json\":\n                 table = pj.read_json(f, **options)\n             else:\n                 raise ValueError(f\"Unsupported format: {source_format}\")\n                 \n         return table\n         \n     def _apply_metadata_extraction(self, file_path: str, table: pa.Table) -> pa.Table:\n         extractor = self.config.extract_metadata_from_filename\n         if not extractor:\n             return table\n             \n         filename = os.path.basename(file_path)\n         match = re.search(extractor.regex, filename)\n         \n         if not match:\n             logger.warning(f\"Filename {filename} did not match extraction regex {extractor.regex}\")\n             return table\n             \n         metadata = match.groupdict()\n         \n         # Append columns to the table\n         for col_name, col_value in metadata.items():\n             if col_name not in table.column_names:\n                 # Create an array of the same length as the table\n                 value_array = pa.array([col_value] * table.num_rows)\n                 table = table.append_column(col_name, value_array)\n                 \n         return table\n         \n     def _write_dataset(self, table: pa.Table):\n         dest = self.config.destination\n         \n         # Ensure partition columns exist in the table before attempting to partition\n         missing_cols = [col for col in dest.partition_cols if col not in table.column_names]\n         if missing_cols:\n              raise ValueError(f\"Partition columns missing from data: {missing_cols}\")\n \n         # Partitioning scheme setup\n         # We need to know the types. If they were added by regex, they are strings.\n         # If they were in the data, they might be other types.\n         # ds.partitioning can infer from schema if we just pass the column names\n         partitioning = ds.partitioning(\n             pa.schema([table.schema.field(col) for col in dest.partition_cols]),\n             flavor=\"hive\"\n         )\n         \n         dest_fs, dest_path = fsspec.core.url_to_fs(dest.uri)\n         \n         ds.write_dataset(\n             table,\n             base_dir=dest_path,\n             filesystem=dest_fs,\n             format=dest.format,\n             partitioning=partitioning,\n             existing_data_behavior=\"overwrite_or_ignore\",\n             **dest.write_options\n         )\n         logger.info(f\"Successfully wrote partitioned dataset to {dest.uri}\")\n         \n     def _cleanup_file(self, fs: fsspec.AbstractFileSystem, file_path: str):\n         action = self.config.cleanup_action\n         if action == \"none\":\n             return\n         elif action == \"delete\":\n             fs.rm(file_path)\n             logger.info(f\"Deleted source file {file_path}\")\n         elif action == \"archive\":\n             archive_uri = self.config.archive_uri\n             archive_fs, archive_path = fsspec.core.url_to_fs(archive_uri)\n             \n             filename = os.path.basename(file_path)\n             dest_archive_path = f\"{archive_path.rstrip('/')}/{filename}\"\n             \n             # Use appropriate move/copy\n             if type(fs) == type(archive_fs):\n                  try:\n                      fs.mv(file_path, dest_archive_path)\n                  except Exception:\n                      # Fallback to copy/delete if mv fails (e.g. across buckets)\n                      self._copy_and_delete(fs, file_path, archive_fs, dest_archive_path)\n             else:\n                  self._copy_and_delete(fs, file_path, archive_fs, dest_archive_path)\n                  \n             logger.info(f\"Archived source file to {archive_uri}/{filename}\")\n \n     def _copy_and_delete(self, fs, src_path, dest_fs, dest_path):\n          with fs.open(src_path, 'rb') as f_in:\n              with dest_fs.open(dest_path, 'wb') as f_out:\n                  # Read in chunks to avoid memory issues for very large files\n                  while True:\n                      chunk = f_in.read(1024 * 1024 * 8) # 8MB chunks\n                      if not chunk:\n                          break\n                      f_out.write(chunk)\n          fs.rm(src_path)\n \n"
}
```

**Tool Call: Viewing /Users/admin/Storage/Git/data/lake-sort/README.md**
Status: Completed

```json
{
  "content": "1. # Data Lake Sorter (`lake-sort`)\n2. \n3. A headless Python utility designed for seamless integration into data orchestrators (Airflow, Prefect, Dagster). It automates the process of ingesting flat files (CSV, TSV, JSON, Parquet) from a dropzone, optionally deriving metadata from filenames, and writing them out into an optimized, partitioned structure in your data lake.\n4. \n5. ## Features\n6. \n7. - **Format Agnostic**: Reads CSV, TSV, JSON, and Parquet out of the box using PyArrow.\n8. - **Configurable Partitioning**: Extract partition structures directly from the data columns, or fallback to extracting them from filenames using regex (perfect for `latest_file_YYYYMMDD.csv` patterns).\n9. - **Lake Optimized**: Writes natively partitioned datasets (Hive flavor e.g., `year=2026/month=06/day=05`) using PyArrow, typically converting to Parquet for performance.\n10. - **Filesystem Agnostic**: Powered by `fsspec`, supporting `s3://`, `gcs://`, `abfs://`, or local paths transparently.\n11. - **Type Validated Config**: Uses `pydantic` to ensure configuration contracts are strictly enforced before processing begins.\n12. - **Headless & Composable**: No CLI overhead required. It exposes a simple Python API built specifically for `@task` or `@op` decorators.\n13. \n14. ## Installation\n15. \n16. This project is packaged with `pyproject.toml` and designed to be managed using `uv`.\n17. \n18. ```bash\n19. # Install the package and dependencies\n20. uv pip install -e .\n21. ```\n22. \n23. *(Note: Depending on your cloud provider, you may need additional `fsspec` backends like `s3fs`, `gcsfs`, or `adlfs`)*\n24. \n25. ## Quick Start (Airflow / Prefect / Dagster)\n26. \n27. The sorter expects a `JobConfig` object that dictates the source, destination, and rules.\n28. \n29. ```python\n30. from lake_sort import LakeSorter, JobConfig, SourceConfig, DestinationConfig, MetadataExtractionConfig\n31. \n32. # Define your ingestion job\n33. config = JobConfig(\n34.     source=SourceConfig(\n35.         uri=\"s3://my-company-dropzone/inbound/sales\",\n36.         format=\"csv\",\n37.         pattern=\"latest_file_*.csv\"\n38.     ),\n39.     destination=DestinationConfig(\n40.         uri=\"s3://company-data-lake/curated/sales_data\",\n41.         format=\"parquet\",\n42.         partition_cols=[\"year\", \"month\", \"day\"]\n43.     ),\n44.     # Extract missing partition data from the filename!\n45.     extract_metadata_from_filename=MetadataExtractionConfig(\n46.         regex=r\"latest_file_(?P<year>\\d{4})(?P<month>\\d{2})(?P<day>\\d{2})\\.csv\"\n47.     ),\n48.     cleanup_action=\"delete\" # Removes the original file after successful ingestion\n49. )\n50. \n51. # Run it\n52. LakeSorter(config).run()\n53. ```\n54. \n55. ## How It Works\n56. \n57. 1. **Discovery**: Scans the `SourceConfig.uri` for files matching `pattern`.\n58. 2. **Reading**: Loads the file into memory as a PyArrow Table (chunking available for large files by passing pyarrow read_options).\n59. 3. **Metadata Extraction**: If configured, applies the `MetadataExtractionConfig` regex to the filename. Any extracted named groups (e.g., `(?P<year>\\d{4})`) are appended to the PyArrow Table as new columns.\n60. 4. **Partitioning**: Uses PyArrow Dataset API to physically partition the data into folders based on `DestinationConfig.partition_cols`.\n61. 5. **Writing**: Writes the dataset to the destination URI (often in Parquet format for query performance).\n62. 6. **Cleanup**: Deletes or archives the original source file based on `cleanup_action`.\n63. ",
  "detailedContent": "\ndiff --git a/Users/admin/Storage/Git/data/lake-sort/README.md b/Users/admin/Storage/Git/data/lake-sort/README.md\nindex 0000000..0000000 100644\n--- a/Users/admin/Storage/Git/data/lake-sort/README.md\n+++ b/Users/admin/Storage/Git/data/lake-sort/README.md\n@@ -1,63 +1,63 @@\n # Data Lake Sorter (`lake-sort`)\n \n A headless Python utility designed for seamless integration into data orchestrators (Airflow, Prefect, Dagster). It automates the process of ingesting flat files (CSV, TSV, JSON, Parquet) from a dropzone, optionally deriving metadata from filenames, and writing them out into an optimized, partitioned structure in your data lake.\n \n ## Features\n \n - **Format Agnostic**: Reads CSV, TSV, JSON, and Parquet out of the box using PyArrow.\n - **Configurable Partitioning**: Extract partition structures directly from the data columns, or fallback to extracting them from filenames using regex (perfect for `latest_file_YYYYMMDD.csv` patterns).\n - **Lake Optimized**: Writes natively partitioned datasets (Hive flavor e.g., `year=2026/month=06/day=05`) using PyArrow, typically converting to Parquet for performance.\n - **Filesystem Agnostic**: Powered by `fsspec`, supporting `s3://`, `gcs://`, `abfs://`, or local paths transparently.\n - **Type Validated Config**: Uses `pydantic` to ensure configuration contracts are strictly enforced before processing begins.\n - **Headless & Composable**: No CLI overhead required. It exposes a simple Python API built specifically for `@task` or `@op` decorators.\n \n ## Installation\n \n This project is packaged with `pyproject.toml` and designed to be managed using `uv`.\n \n ```bash\n # Install the package and dependencies\n uv pip install -e .\n ```\n \n *(Note: Depending on your cloud provider, you may need additional `fsspec` backends like `s3fs`, `gcsfs`, or `adlfs`)*\n \n ## Quick Start (Airflow / Prefect / Dagster)\n \n The sorter expects a `JobConfig` object that dictates the source, destination, and rules.\n \n ```python\n from lake_sort import LakeSorter, JobConfig, SourceConfig, DestinationConfig, MetadataExtractionConfig\n \n # Define your ingestion job\n config = JobConfig(\n     source=SourceConfig(\n         uri=\"s3://my-company-dropzone/inbound/sales\",\n         format=\"csv\",\n         pattern=\"latest_file_*.csv\"\n     ),\n     destination=DestinationConfig(\n         uri=\"s3://company-data-lake/curated/sales_data\",\n         format=\"parquet\",\n         partition_cols=[\"year\", \"month\", \"day\"]\n     ),\n     # Extract missing partition data from the filename!\n     extract_metadata_from_filename=MetadataExtractionConfig(\n         regex=r\"latest_file_(?P<year>\\d{4})(?P<month>\\d{2})(?P<day>\\d{2})\\.csv\"\n     ),\n     cleanup_action=\"delete\" # Removes the original file after successful ingestion\n )\n \n # Run it\n LakeSorter(config).run()\n ```\n \n ## How It Works\n \n 1. **Discovery**: Scans the `SourceConfig.uri` for files matching `pattern`.\n 2. **Reading**: Loads the file into memory as a PyArrow Table (chunking available for large files by passing pyarrow read_options).\n 3. **Metadata Extraction**: If configured, applies the `MetadataExtractionConfig` regex to the filename. Any extracted named groups (e.g., `(?P<year>\\d{4})`) are appended to the PyArrow Table as new columns.\n 4. **Partitioning**: Uses PyArrow Dataset API to physically partition the data into folders based on `DestinationConfig.partition_cols`.\n 5. **Writing**: Writes the dataset to the destination URI (often in Parquet format for query performance).\n 6. **Cleanup**: Deletes or archives the original source file based on `cleanup_action`.\n \n"
}
```

**Tool Call: Viewing ...admin/Storage/Git/data/lake-sort/pyproject.toml**
Status: Completed

```json
{
  "content": "1. [project]\n2. name = \"lake-sort\"\n3. version = \"0.1.0\"\n4. description = \"A headless Python utility for ingesting and partitioning data lake files.\"\n5. readme = \"README.md\"\n6. requires-python = \">=3.9\"\n7. dependencies = [\n8.     \"pyarrow>=14.0.0\",\n9.     \"fsspec>=2023.10.0\",\n10.     \"s3fs>=2023.10.0\",\n11.     \"pydantic>=2.5.0\",\n12.     \"pandas>=2.0.0\"\n13. ]\n14. \n15. [build-system]\n16. requires = [\"hatchling\"]\n17. build-backend = \"hatchling.build\"\n18. \n19. [tool.uv]\n20. dev-dependencies = [\n21.     \"pytest>=7.0.0\",\n22. ]\n23. ",
  "detailedContent": "\ndiff --git a/Users/admin/Storage/Git/data/lake-sort/pyproject.toml b/Users/admin/Storage/Git/data/lake-sort/pyproject.toml\nindex 0000000..0000000 100644\n--- a/Users/admin/Storage/Git/data/lake-sort/pyproject.toml\n+++ b/Users/admin/Storage/Git/data/lake-sort/pyproject.toml\n@@ -1,23 +1,23 @@\n [project]\n name = \"lake-sort\"\n version = \"0.1.0\"\n description = \"A headless Python utility for ingesting and partitioning data lake files.\"\n readme = \"README.md\"\n requires-python = \">=3.9\"\n dependencies = [\n     \"pyarrow>=14.0.0\",\n     \"fsspec>=2023.10.0\",\n     \"s3fs>=2023.10.0\",\n     \"pydantic>=2.5.0\",\n     \"pandas>=2.0.0\"\n ]\n \n [build-system]\n requires = [\"hatchling\"]\n build-backend = \"hatchling.build\"\n \n [tool.uv]\n dev-dependencies = [\n     \"pytest>=7.0.0\",\n ]\n \n"
}
```

**Tool Call: Viewing /Users/admin/Storage/Git/data/lake-sort/example.py**
Status: Completed

```json
{
  "content": "1. import logging\n2. from lake_sort import (\n3.     LakeSorter, \n4.     JobConfig, \n5.     SourceConfig, \n6.     DestinationConfig, \n7.     MetadataExtractionConfig\n8. )\n9. \n10. # Setup basic logging for demonstration\n11. logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')\n12. \n13. def run_daily_ingestion():\n14.     \"\"\"\n15.     Example function that could be wrapped in an @task for Airflow or @op for Dagster.\n16.     \"\"\"\n17.     # 1. Define the configuration for this job\n18.     config = JobConfig(\n19.         source=SourceConfig(\n20.             uri=\"s3://my-company-dropzone/inbound/sales\",\n21.             format=\"csv\",\n22.             pattern=\"latest_file_*.csv\"\n23.         ),\n24.         destination=DestinationConfig(\n25.             uri=\"s3://company-data-lake/curated/sales_data\",\n26.             format=\"parquet\",\n27.             partition_cols=[\"year\", \"month\", \"day\"]\n28.         ),\n29.         # Extract the partition columns from the filename since they aren't in the CSV\n30.         extract_metadata_from_filename=MetadataExtractionConfig(\n31.             regex=r\"latest_file_(?P<year>\\d{4})(?P<month>\\d{2})(?P<day>\\d{2})\\.csv\"\n32.         ),\n33.         # Delete the file from the dropzone after successful processing\n34.         cleanup_action=\"delete\"\n35.     )\n36. \n37.     # 2. Initialize and run the sorter\n38.     sorter = LakeSorter(config)\n39.     sorter.run()\n40. \n41. if __name__ == \"__main__\":\n42.     # In a real environment, you'd execute this via your orchestrator.\n43.     # For local testing, you can change the URIs to local paths like \"/tmp/dropzone\"\n44.     # run_daily_ingestion()\n45.     print(\"Example script loaded. See source for usage.\")\n46. ",
  "detailedContent": "\ndiff --git a/Users/admin/Storage/Git/data/lake-sort/example.py b/Users/admin/Storage/Git/data/lake-sort/example.py\nindex 0000000..0000000 100644\n--- a/Users/admin/Storage/Git/data/lake-sort/example.py\n+++ b/Users/admin/Storage/Git/data/lake-sort/example.py\n@@ -1,46 +1,46 @@\n import logging\n from lake_sort import (\n     LakeSorter, \n     JobConfig, \n     SourceConfig, \n     DestinationConfig, \n     MetadataExtractionConfig\n )\n \n # Setup basic logging for demonstration\n logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')\n \n def run_daily_ingestion():\n     \"\"\"\n     Example function that could be wrapped in an @task for Airflow or @op for Dagster.\n     \"\"\"\n     # 1. Define the configuration for this job\n     config = JobConfig(\n         source=SourceConfig(\n             uri=\"s3://my-company-dropzone/inbound/sales\",\n             format=\"csv\",\n             pattern=\"latest_file_*.csv\"\n         ),\n         destination=DestinationConfig(\n             uri=\"s3://company-data-lake/curated/sales_data\",\n             format=\"parquet\",\n             partition_cols=[\"year\", \"month\", \"day\"]\n         ),\n         # Extract the partition columns from the filename since they aren't in the CSV\n         extract_metadata_from_filename=MetadataExtractionConfig(\n             regex=r\"latest_file_(?P<year>\\d{4})(?P<month>\\d{2})(?P<day>\\d{2})\\.csv\"\n         ),\n         # Delete the file from the dropzone after successful processing\n         cleanup_action=\"delete\"\n     )\n \n     # 2. Initialize and run the sorter\n     sorter = LakeSorter(config)\n     sorter.run()\n \n if __name__ == \"__main__\":\n     # In a real environment, you'd execute this via your orchestrator.\n     # For local testing, you can change the URIs to local paths like \"/tmp/dropzone\"\n     # run_daily_ingestion()\n     print(\"Example script loaded. See source for usage.\")\n \n"
}
```

**Tool Call: Viewing ...torage/Git/data/lake-sort/lake_sort/__init__.py**
Status: Completed

```json
{
  "content": "1. from .config import JobConfig, SourceConfig, DestinationConfig, MetadataExtractionConfig\n2. from .core import LakeSorter\n3. \n4. __all__ = [\n5.     \"JobConfig\",\n6.     \"SourceConfig\", \n7.     \"DestinationConfig\",\n8.     \"MetadataExtractionConfig\",\n9.     \"LakeSorter\"\n10. ]\n11. ",
  "detailedContent": "\ndiff --git a/Users/admin/Storage/Git/data/lake-sort/lake_sort/__init__.py b/Users/admin/Storage/Git/data/lake-sort/lake_sort/__init__.py\nindex 0000000..0000000 100644\n--- a/Users/admin/Storage/Git/data/lake-sort/lake_sort/__init__.py\n+++ b/Users/admin/Storage/Git/data/lake-sort/lake_sort/__init__.py\n@@ -1,11 +1,11 @@\n from .config import JobConfig, SourceConfig, DestinationConfig, MetadataExtractionConfig\n from .core import LakeSorter\n \n __all__ = [\n     \"JobConfig\",\n     \"SourceConfig\", \n     \"DestinationConfig\",\n     \"MetadataExtractionConfig\",\n     \"LakeSorter\"\n ]\n \n"
}
```

## Assistant

Reviewed `PRD.md` against the current implementation. The project has a solid minimal core, but it needs production hardening before it is safe for orchestrated data lake ingestion.

**Main recommendation:** treat the next milestone as a reliability release, not a feature expansion. The highest-value work is DLQ routing, manifest output, test coverage, and explicit failure semantics.

## Current state

Implemented today:

| Area | Status |
|---|---|
| Pydantic config models | Basic support exists |
| CSV / TSV / JSON / Parquet reads | Implemented via PyArrow |
| Hive-style partitioned writes | Implemented via `pyarrow.dataset.write_dataset` |
| Filename regex metadata extraction | Implemented |
| Delete/archive cleanup | Basic implementation exists |
| Manifest output | Missing |
| DLQ routing | Missing |
| Schema enforcement | Missing |
| Concurrency | Missing |
| Tests | Missing |
| Strong orchestrator failure behavior | Missing |

## Key implementation suggestions

1. **Add structured result types before adding concurrency**

   `LakeSorter.run()` currently returns `None` and logs errors. That makes it hard for Airflow, Dagster, or Prefect to know what happened. Introduce explicit result models first:

   ```python
   class FileResult(BaseModel):
       source_uri: str
       status: Literal["success", "failed", "skipped"]
       output_uri: str | None = None
       partitions: list[dict[str, str]] = []
       error: str | None = None
       archived_uri: str | None = None
       dlq_uri: str | None = None

   class RunManifest(BaseModel):
       job_id: str
       status: Literal["success", "partial_success", "failed"]
       files: list[FileResult]
       processed_count: int
       failed_count: int
   ```

   This should become the public contract of `LakeSorter.run()`.

2. **Replace broad logging-only error handling**

   Current behavior catches `Exception`, logs it, and continues. That avoids crashing but can hide failed ingestion from the orchestrator.

   Add config such as:

   ```python
   fail_fast: bool = False
   fail_on_any_error: bool = False
   error_uri: str | None = None
   ```

   Recommended behavior:

   - malformed file + `error_uri` configured → move to DLQ, record failure, continue
   - malformed file + no `error_uri` → record failure
   - `fail_fast=True` → stop immediately
   - `fail_on_any_error=True` → finish batch, then raise summarized exception if any failed

3. **Implement DLQ before concurrency**

   DLQ is the most important production feature. It prevents poison files from breaking every future run.

   Suggested DLQ behavior:

   - Preserve original filename.
   - Avoid collisions by adding timestamp or content hash.
   - Write a sidecar metadata file if possible:

     ```json
     {
       "source_uri": "...",
       "error_type": "ArrowInvalid",
       "error_message": "...",
       "failed_at": "...",
       "job_id": "..."
     }
     ```

   This makes debugging much easier than just moving the bad file.

4. **Use `model_validator` for cross-field config validation**

   `JobConfig.archive_uri` validation should be a model-level validator, not a field validator. Cross-field checks are clearer and more reliable:

   ```python
   @model_validator(mode="after")
   def validate_cleanup_config(self):
       if self.cleanup_action == "archive" and not self.archive_uri:
           raise ValueError("archive_uri must be provided when cleanup_action='archive'")
       return self
   ```

   Add similar validation for:

   - `error_uri` when DLQ is enabled
   - destination partition columns
   - metadata regex named groups matching partition columns when metadata extraction is configured

5. **Add schema enforcement as a separate validation stage**

   Avoid burying schema logic inside `_read_file()`. A clearer pipeline is:

   ```text
   discover → read → inject metadata → validate/cast schema → validate partition columns → write → cleanup/archive → manifest
   ```

   Suggested config:

   ```python
   schema: pa.Schema | None = None
   schema_mode: Literal["strict", "cast", "none"] = "none"
   ```

   Recommended semantics:

   - `strict`: table schema must match exactly
   - `cast`: allow safe PyArrow casts
   - `none`: current inferred behavior

6. **Be careful with concurrent writes**

   Concurrency should not be added as a thin wrapper around `_process_file()` until output naming and collision behavior are deterministic.

   Risks:

   - multiple files writing to the same partition at once
   - non-deterministic output filenames
   - partial writes if one worker fails
   - cleanup happening after partially successful writes

   Suggested config:

   ```python
   max_workers: int = 1
   write_mode: Literal["append", "overwrite_partition", "error_if_exists"] = "append"
   ```

   Also consider adding a unique `basename_template` per source file/job to avoid part-file collisions.

7. **Add staging for safer writes**

   For production, write to a temporary staging location first, then promote to the final destination after success.

   Example:

   ```text
   destination/_lake_sort_staging/{job_id}/{file_id}/...
   destination/year=2026/month=06/day=05/...
   ```

   This avoids leaving broken final partitions when a worker crashes midway.

8. **Remove unused dependency unless needed**

   `pandas>=2.0.0` is currently listed but not used. Since the project is intentionally PyArrow-first, remove it unless there is a planned feature requiring pandas.

## Comprehensive feature plan

### Phase 1 — Foundation and correctness

**Goal:** make the current single-threaded utility predictable, testable, and orchestrator-friendly.

Features:

1. Add result/manifest models.
2. Change `LakeSorter.run()` to return a manifest.
3. Add explicit file statuses: success, failed, skipped.
4. Replace logging-only errors with structured failure records.
5. Add model-level config validation.
6. Validate metadata regex named groups against partition columns.
7. Add tests for config validation, discovery, metadata extraction, partition validation, and cleanup modes.

Acceptance criteria:

- `run()` always returns a structured manifest unless configured to raise.
- Bad config fails before processing files.
- Missing partition columns produce a clear structured error.
- Existing happy path still writes Hive-style partitions.

### Phase 2 — DLQ and failure policy

**Goal:** make poison files non-blocking and inspectable.

Features:

1. Add `error_uri`.
2. Add `_move_to_error_uri()` / DLQ routing.
3. Add DLQ sidecar metadata.
4. Add `fail_fast` and `fail_on_any_error`.
5. Add collision-safe DLQ naming.
6. Add tests for corrupt CSV/JSON, missing partition fields, schema failures, and cleanup interaction.

Acceptance criteria:

- One bad file does not block the rest of the batch when DLQ is configured.
- Bad files are removed from the dropzone.
- Manifest records DLQ destination and error details.
- Orchestrators can choose whether partial success should raise.

### Phase 3 — Schema enforcement

**Goal:** prevent schema drift from polluting curated data.

Features:

1. Add optional source schema config.
2. Add schema modes: `none`, `strict`, `cast`.
3. Validate schema after metadata injection.
4. Send schema failures to DLQ.
5. Add schema tests for missing columns, extra columns, incompatible types, and safe casts.

Acceptance criteria:

- Strict mode rejects drift.
- Cast mode permits safe conversions.
- Schema failures never write partial curated data.
- Manifest clearly distinguishes parse errors from schema errors.

### Phase 4 — Safer writes and idempotency

**Goal:** avoid duplicate, partial, or conflicting output.

Features:

1. Add `job_id` generation.
2. Add deterministic source file IDs.
3. Add configurable write modes.
4. Add staging writes.
5. Add optional commit/promotion step.
6. Add unique output basename templates.
7. Add tests for reruns and same-partition multi-file ingestion.

Acceptance criteria:

- Rerunning a job does not silently corrupt output.
- Concurrent or repeated writes do not collide.
- Partial failed writes do not appear as successful final partitions.

### Phase 5 — Concurrency

**Goal:** improve throughput after correctness is established.

Features:

1. Add `max_workers`.
2. Use `ThreadPoolExecutor` for file-level parallelism.
3. Keep manifest aggregation thread-safe.
4. Ensure cleanup/DLQ happens per-file only after that file’s write result is known.
5. Add tests for multiple files writing to same and different partitions.

Acceptance criteria:

- `max_workers=1` preserves current deterministic behavior.
- Higher worker counts improve throughput without changing manifest shape.
- Failures in one worker do not lose results from other workers.

### Phase 6 — Format and storage polish

**Goal:** round out lake-oriented usability.

Features:

1. Support compression/write options cleanly.
2. Add optional file extension filtering.
3. Add cloud backend extras:

   ```toml
   lake-sort[s3]
   lake-sort[gcs]
   lake-sort[azure]
   ```

4. Improve archive behavior for same-filesystem vs cross-filesystem moves.
5. Document backend-specific requirements.

Acceptance criteria:

- Local tests remain cloud-free.
- Users can install only the cloud backend they need.
- Archive and DLQ behavior is documented per storage type.

### Phase 7 — Documentation and examples

**Goal:** make the package easy to adopt in real orchestrators.

Deliverables:

1. README quickstart updated to show manifest output.
2. Airflow task example.
3. Dagster op example.
4. Prefect task example.
5. DLQ example.
6. Schema enforcement example.
7. Recommended production config example.
8. Clear “out of scope” section preserving the headless/no-CLI direction.

## Suggested implementation order

1. Manifest/result models.
2. Config validation cleanup.
3. Test harness with local temp directories.
4. DLQ routing.
5. Schema enforcement.
6. Staging/idempotency.
7. Concurrency.
8. Documentation examples.

This order avoids building concurrency on top of unclear failure semantics, which is the biggest architectural risk in the current PRD.
