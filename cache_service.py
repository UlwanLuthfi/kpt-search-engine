import hashlib
import json
import os
import threading
import time
import uuid
from typing import Any, Callable

import redis

_RELEASE_LOCK_LUA = """
if redis.call("get", KEYS[1]) == ARGV[1] then
    return redis.call("del", KEYS[1])
else
    return 0
end
"""

CACHE_PREFIX = "kpt:search:"
LOCK_PREFIX = "kpt:lock:"


class SearchCacheService:
    """Redis-backed cache with distributed lock, circuit breaker, and fallback."""

    def __init__(
        self,
        redis_url: str | None = None,
        cooldown_sec: float | None = None,
    ) -> None:
        self.redis_url = redis_url or os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
        self.cooldown_sec = (
            cooldown_sec
            if cooldown_sec is not None
            else float(os.getenv("REDIS_CIRCUIT_COOLDOWN_SEC", "5.0"))
        )
        self._circuit_lock = threading.Lock()
        self._circuit_open_until = 0.0
        self._last_error: str | None = None
        self.client = redis.Redis.from_url(
            self.redis_url,
            decode_responses=True,
            socket_connect_timeout=1.0,
            socket_timeout=1.0,
        )

    @staticmethod
    def build_key(
        query: str,
        case_sensitive: bool,
        whole_word: bool,
        fingerprint: str,
    ) -> str:
        raw = f"{query.strip()}|{case_sensitive}|{whole_word}|{fingerprint}"
        digest = hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]
        return f"{CACHE_PREFIX}{digest}"

    def _is_circuit_open(self) -> bool:
        with self._circuit_lock:
            return time.monotonic() < self._circuit_open_until

    def _circuit_state(self) -> tuple[bool, float, str | None]:
        with self._circuit_lock:
            remaining = max(0.0, self._circuit_open_until - time.monotonic())
            return remaining > 0.0, remaining, self._last_error

    def _trip_circuit(self, exc: Exception) -> None:
        with self._circuit_lock:
            self._circuit_open_until = time.monotonic() + self.cooldown_sec
            self._last_error = f"{type(exc).__name__}: {exc}"

    def _reset_circuit(self) -> None:
        with self._circuit_lock:
            self._circuit_open_until = 0.0
            self._last_error = None

    def get_status(self) -> dict[str, Any]:
        is_open, remaining, last_err = self._circuit_state()
        if is_open:
            return {
                "connected": False,
                "used_memory_human": "-",
                "key_count": 0,
                "error": f"Circuit open ({remaining:.1f}s remaining) | {last_err}",
            }

        try:
            self.client.ping()
            mem_info = self.client.info("memory")
            key_count = sum(
                1 for _ in self.client.scan_iter(match=f"{CACHE_PREFIX}*", count=100)
            )
            self._reset_circuit()
            return {
                "connected": True,
                "used_memory_human": mem_info.get("used_memory_human", "unknown"),
                "key_count": key_count,
                "error": None,
            }
        except (redis.RedisError, OSError) as exc:
            self._trip_circuit(exc)
            return {
                "connected": False,
                "used_memory_human": "-",
                "key_count": 0,
                "error": f"{type(exc).__name__}: {exc}",
            }

    def get_cached(self, cache_key: str) -> dict[str, Any] | None:
        raw = self.client.get(cache_key)
        if raw is None:
            return None
        return json.loads(raw)

    def set_cached(self, cache_key: str, payload: dict[str, Any], ttl: int = 300) -> None:
        self.client.setex(cache_key, ttl, json.dumps(payload))

    def clear_cache(self) -> int:
        if self._is_circuit_open():
            return 0
        deleted = 0
        try:
            for key in self.client.scan_iter(match=f"{CACHE_PREFIX}*", count=100):
                deleted += self.client.delete(key)
            self._reset_circuit()
        except (redis.RedisError, OSError) as exc:
            self._trip_circuit(exc)
        return deleted

    def _release_lock(self, lock_key: str, token: str) -> None:
        try:
            self.client.eval(_RELEASE_LOCK_LUA, 1, lock_key, token)
        except (redis.RedisError, OSError):
            pass

    def execute_with_cache_and_lock(
        self,
        cache_key: str,
        compute_fn: Callable[[], dict[str, Any]],
        ttl: int = 300,
        lock_ttl: int = 30,
        wait_timeout: float = 15.0,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        """Return (search_result, cache_meta) with anti-stampede locking and circuit breaker."""
        started = time.perf_counter()

        if self._is_circuit_open():
            result = compute_fn()
            return result, {
                "cache_status": "BYPASS_REDIS_DOWN",
                "lock_role": "circuit_open",
                "computed": True,
                "wall_ms": round((time.perf_counter() - started) * 1000, 2),
            }

        try:
            cached = self.get_cached(cache_key)
            if cached is not None:
                self._reset_circuit()
                return cached, {
                    "cache_status": "HIT",
                    "lock_role": "bypassed",
                    "computed": False,
                    "wall_ms": round((time.perf_counter() - started) * 1000, 2),
                }

            lock_key = f"{LOCK_PREFIX}{cache_key}"
            token = uuid.uuid4().hex
            acquired = bool(self.client.set(lock_key, token, nx=True, ex=lock_ttl))

            if acquired:
                try:
                    cached_after_lock = self.get_cached(cache_key)
                    if cached_after_lock is not None:
                        self._reset_circuit()
                        return cached_after_lock, {
                            "cache_status": "HIT",
                            "lock_role": "leader_double_check",
                            "computed": False,
                            "wall_ms": round((time.perf_counter() - started) * 1000, 2),
                        }

                    result = compute_fn()
                    try:
                        self.set_cached(cache_key, result, ttl=ttl)
                        self._reset_circuit()
                    except (redis.RedisError, OSError) as exc:
                        self._trip_circuit(exc)
                        return result, {
                            "cache_status": "BYPASS_REDIS_DOWN",
                            "lock_role": "fallback_after_compute",
                            "computed": True,
                            "wall_ms": round((time.perf_counter() - started) * 1000, 2),
                        }

                    return result, {
                        "cache_status": "MISS",
                        "lock_role": "leader",
                        "computed": True,
                        "wall_ms": round((time.perf_counter() - started) * 1000, 2),
                    }
                finally:
                    self._release_lock(lock_key, token)

            deadline = time.monotonic() + wait_timeout
            while time.monotonic() < deadline:
                time.sleep(0.15)
                waited_cached = self.get_cached(cache_key)
                if waited_cached is not None:
                    self._reset_circuit()
                    return waited_cached, {
                        "cache_status": "HIT_AFTER_WAIT",
                        "lock_role": "follower_waited",
                        "computed": False,
                        "wall_ms": round((time.perf_counter() - started) * 1000, 2),
                    }

            result = compute_fn()
            return result, {
                "cache_status": "TIMEOUT_FALLBACK",
                "lock_role": "follower_computed",
                "computed": True,
                "wall_ms": round((time.perf_counter() - started) * 1000, 2),
            }

        except (redis.RedisError, OSError) as exc:
            self._trip_circuit(exc)
            result = compute_fn()
            return result, {
                "cache_status": "BYPASS_REDIS_DOWN",
                "lock_role": "fallback",
                "computed": True,
                "wall_ms": round((time.perf_counter() - started) * 1000, 2),
            }
