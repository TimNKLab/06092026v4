"""Null caching utilities for ETL operations (No-Redis Solo Mode)."""
import json
from typing import Any, Optional

from etl.config import CACHE_TTL

class NullRedis:
    """Mock Redis client that does nothing."""
    def get(self, name): return None
    def mget(self, keys): return [None] * len(keys)
    def setex(self, name, time, value): pass
    def delete(self, *names): pass
    def pipeline(self): return self
    def execute(self): return []

_null_client = NullRedis()

def get_redis_client():
    """Returns a null client since Redis is deprecated in Solo Mode."""
    return _null_client

def cache_get(key: str) -> Optional[Any]:
    return None

def cache_set(key: str, value: Any, ttl: int = CACHE_TTL):
    pass

def cache_delete(key: str):
    pass
