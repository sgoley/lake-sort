from datetime import datetime
from typing import List, Literal, Optional

from pydantic import BaseModel, Field


class FileResult(BaseModel):
    source_uri: str
    status: Literal["success", "dlq", "failed"]
    rows_processed: Optional[int] = None
    output_partitions: List[str] = Field(default_factory=list)
    dlq_uri: Optional[str] = None
    cleanup_uri: Optional[str] = None
    error: Optional[str] = None


class RunManifest(BaseModel):
    job_status: Literal["completed", "completed_with_errors", "failed"]
    total_files: int
    succeeded: int
    failed: int
    dlq_count: int
    start_time: datetime
    end_time: datetime
    duration_seconds: float
    files: List[FileResult] = Field(default_factory=list)
    written_partitions: List[str] = Field(default_factory=list)
