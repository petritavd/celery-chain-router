"""Pytest configuration for chain router tests."""

import pytest


@pytest.fixture(scope="session")
def redis_available():
    """Check if Redis is available for testing."""
    try:
        import redis
        r = redis.Redis(host='localhost', port=6379)
        r.ping()
        return True
    except Exception:
        return False
