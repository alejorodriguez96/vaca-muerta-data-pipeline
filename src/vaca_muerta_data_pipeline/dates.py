from collections.abc import Iterator
from datetime import date, timedelta


def split_range(start: date, end: date, max_days: int) -> Iterator[tuple[date, date]]:
    """Split [start, end] into consecutive ranges of at most max_days days.

    Both bounds are inclusive. APIs that cap how many records they return per
    request (BCRA returns up to 1000) can then be called once per chunk.
    """
    if start > end:
        raise ValueError(f"start ({start}) must not be after end ({end})")
    chunk_start = start
    while chunk_start <= end:
        chunk_end = min(chunk_start + timedelta(days=max_days - 1), end)
        yield chunk_start, chunk_end
        chunk_start = chunk_end + timedelta(days=1)
