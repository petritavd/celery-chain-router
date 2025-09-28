import pytest
import redis
import os
import time
from celery import Celery

@pytest.fixture(scope="session")
def redis_available():
    """Check if Redis is available for testing."""
    try:
        r = redis.Redis(host='localhost', port=6379)
        r.ping()
        return True
    except:
        return False

@pytest.fixture(scope="session")
def celery_app():
    """Create a Celery app for testing."""
    app = Celery('test_app')
    app.conf.update(
        broker_url='redis://localhost:6379/0',
        result_backend='redis://localhost:6379/0',
        task_serializer='json',
        accept_content=['json'],
        result_serializer='json',
        task_track_started=True,
    )
    return app 