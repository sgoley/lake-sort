import logging
import pyarrow as pa
from lake_sort import (
    LakeSorter, 
    JobConfig, 
    SourceConfig, 
    DestinationConfig, 
    MetadataExtractionConfig
)

# Setup basic logging for demonstration
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

def run_daily_ingestion():
    """
    Example function that could be wrapped in an @task for Airflow or @op for Dagster.
    """
    # 1. Define the configuration for this job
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
        # Extract the partition columns from the filename since they aren't in the CSV
        extract_metadata_from_filename=MetadataExtractionConfig(
            regex=r"latest_file_(?P<year>\d{4})(?P<month>\d{2})(?P<day>\d{2})\.csv"
        ),
        # Delete the file from the dropzone after successful processing
        cleanup_action="delete",
        error_uri="s3://my-company-dropzone/errors/sales",
        max_workers=8,
    )

    # 2. Initialize and run the sorter
    sorter = LakeSorter(config)
    manifest = sorter.run()
    print(manifest.model_dump(mode="json"))

if __name__ == "__main__":
    # In a real environment, you'd execute this via your orchestrator.
    # For local testing, you can change the URIs to local paths like "/tmp/dropzone"
    # run_daily_ingestion()
    print("Example script loaded. See source for usage.")
