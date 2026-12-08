from pyspark.sql import Column
from pyspark.sql import functions as F

# CRITERIA: 1.5 Timestamp standardisation - the accepted source format (the timestamp contract).
#
#   YYYY-MM-DDThh:mm:ss[.ffffff](Z|+hh:mm|-hh:mm)        e.g. 2026-12-01T20:45:00+02:00
#
# ISO 8601 date-time, `T` separator, seconds required, optional fractional seconds (1-6 digits), and an
# explicit UTC offset REQUIRED (`Z` or `+hh:mm` / `-hh:mm`). Anything else is rejected, not guessed.
ISO_8601_PATTERN = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(\.\d{1,6})?(Z|[+-]\d{2}:\d{2})$"


def standardise_timestamp(column: Column | str) -> Column:
    """CRITERIA: 1.5 Timestamp standardisation. The single place timestamp text becomes a TIMESTAMP.

    Enforces ISO 8601 with an explicit offset (see `ISO_8601_PATTERN`) and converts to a UTC instant.

    Accepted : `2026-12-01T20:45:00+02:00`, `2026-12-01T18:45:00Z`, `2026-12-01T18:45:00.250Z`
               (the first two are the same instant).
    Rejected : `2026-12-01 20:45:00` (no `T`), `2026-12-01T20:45:00` (no offset), `2026-12-01` (date only),
               `01/12/2026`, `2026-12-01T20:45:00+0200` (offset without colon), padded with spaces,
               impossible dates such as `2026-13-45T00:00:00Z`, blanks and NULL.
    Output   : Spark TIMESTAMP (an absolute instant), or NULL for anything rejected.

    Why an offset is mandatory: text without one is ambiguous (local time of which system?). Guessing
    UTC would silently shift real events by hours. Requiring the offset makes the result independent of
    the Spark session time zone, so the same input yields the same instant on any machine.

    Rejection is not an error here: NULL is turned by the validator into an `INVALID_*_TIMESTAMP`
    reason, so the row is quarantined with its raw text intact instead of failing the job or vanishing.
    Because every accepted value becomes one canonical instant, hashing, dedup ordering, the MERGE
    version comparison and late-arrival maths all see a single representation, whatever offset the
    source used.
    """
    source = F.col(column) if isinstance(column, str) else column
    return F.when(source.rlike(ISO_8601_PATTERN), F.to_timestamp(source))
