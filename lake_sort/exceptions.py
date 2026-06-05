class LakeSortError(Exception):
    """Base exception for lake-sort."""


class LakeSortFileError(LakeSortError):
    """Base exception for file-level data quality errors."""


class LakeSortParseError(LakeSortFileError):
    """Raised when a source file cannot be parsed."""


class LakeSortSchemaError(LakeSortFileError):
    """Raised when source data violates configured schema or partition rules."""
