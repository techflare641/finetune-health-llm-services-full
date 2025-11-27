import inspect
from functools import wraps
from time import time

from helpers.settings import settings


class TimedCache:
    def __init__(self, ttl_minutes):
        self.ttl_seconds = ttl_minutes * 60
        self.cache = {}

    def set(self, key, value):
        """Store a value in the cache with the current timestamp."""
        self.cache[key] = (value, time())

    def get(self, key):
        """Retrieve a value if it's still valid; otherwise, return None."""
        if key in self.cache:
            value, timestamp = self.cache[key]
            if time() - timestamp < self.ttl_seconds:
                return value
            else:
                del self.cache[key]  # Remove expired key
        return None

    def clear(self):
        """Clear the entire cache."""
        self.cache.clear()

    def remove(self, key):
        """Remove a specific key from the cache."""
        self.cache.pop(key, None)

    def cache_result(self, key_func=None):
        """Decorator to cache function return values using a key function."""

        def decorator(func):
            @wraps(func)
            async def async_wrapper(*args, **kwargs):
                key = (
                    key_func(*args, **kwargs)
                    if key_func
                    else (func.__name__, args, frozenset(kwargs.items()))
                )
                cached_value = self.get(key)

                if cached_value is not None:
                    return cached_value  # Return cached result

                result = await func(*args, **kwargs)  # Await if async
                self.set(key, result)
                return result

            @wraps(func)
            def sync_wrapper(*args, **kwargs):
                key = (
                    key_func(*args, **kwargs)
                    if key_func
                    else (func.__name__, args, frozenset(kwargs.items()))
                )
                cached_value = self.get(key)

                if cached_value is not None:
                    return cached_value  # Return cached result

                result = func(*args, **kwargs)  # Call sync function
                self.set(key, result)
                return result

            return async_wrapper if inspect.iscoroutinefunction(func) else sync_wrapper

        return decorator


DEFAULT_CACHE = TimedCache(ttl_minutes=settings.default_cache_ttl)
