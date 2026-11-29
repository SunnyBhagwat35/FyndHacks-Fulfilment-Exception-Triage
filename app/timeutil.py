from datetime import datetime, timezone


def parse_timestamp(value: str) -> datetime:
    """Parse an ISO-8601 timestamp that carries a UTC offset; return it in UTC.

    Raises ValueError with a short reason. Timestamps without an offset are
    rejected rather than guessed, because the instant they refer to is ambiguous.
    """
    try:
        parsed = datetime.fromisoformat(value.strip())
        if parsed.utcoffset() is None:
            raise ValueError("timestamp has no timezone offset")
        return parsed.astimezone(timezone.utc)
    except OverflowError:
        raise ValueError("timestamp is out of range") from None
    except ValueError as exc:
        if "no timezone offset" in str(exc):
            raise
        raise ValueError("not a valid ISO-8601 timestamp") from None


def to_db(moment: datetime) -> str:
    """Fixed-width UTC text, so string comparison in SQL matches time order."""
    return moment.astimezone(timezone.utc).isoformat(timespec="microseconds")


def from_db(text: str) -> datetime:
    return datetime.fromisoformat(text)


def format_utc(moment: datetime) -> str:
    """API output form: UTC with a Z suffix, e.g. 2026-11-28T04:30:00Z."""
    return moment.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")
