"""Retry Delta writes that conflict with a concurrent writer (stream vs. GDPR erasure)."""
import time

from delta.exceptions import ConcurrentAppendException, ConcurrentDeleteReadException


def with_retry(fn, attempts: int = 5):
    for attempt in range(attempts):
        try:
            return fn()
        except (ConcurrentAppendException, ConcurrentDeleteReadException):
            if attempt == attempts - 1:
                raise
            time.sleep(2 * (attempt + 1))
