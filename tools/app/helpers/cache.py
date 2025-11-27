import time
from collections import OrderedDict


class Cache:
    def __init__(self, max_size=100, ttl=3600):
        self.cache = OrderedDict()
        self.max_size = max_size
        self.ttl = ttl

    def _is_expired(self, key):
        return time.time() > self.cache[key][1]

    def get(self, key):
        if key in self.cache:
            if not self._is_expired(key):
                value, _ = self.cache.pop(key)
                self.cache[key] = (value, time.time() + self.ttl)  # Refresh TTL
                return value
            else:
                del self.cache[key]  # Remove expired item
        return None

    def put(self, key, value):
        if key in self.cache:
            self.cache.pop(key)
        elif len(self.cache) >= self.max_size:
            self.cache.popitem(last=False)  # Remove the first item (oldest)
        self.cache[key] = (value, time.time() + self.ttl)

    def __getitem__(self, key):
        return self.get(key)

    def __setitem__(self, key, value):
        self.put(key, value)

    def __contains__(self, key):
        if key in self.cache and not self._is_expired(key):
            return True
        elif key in self.cache:
            del self.cache[key]  # Remove expired item
        return False

    def __repr__(self):
        return f"{self.__class__.__name__}({self.cache})"
