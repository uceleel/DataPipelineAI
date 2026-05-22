"""
APIConnector — REST/GraphQL API data connector.
Handles API authentication, rate limiting, pagination,
and response parsing for data ingestion from external APIs.
"""
import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any

logger = logging.getLogger(__name__)


@dataclass
class APIConfig:
    base_url: str
    auth_type: str = "none"  # "none", "api_key", "bearer", "oauth2"
    api_key: str = ""
    bearer_token: str = ""
    rate_limit: int = 100  # requests per minute
    timeout: int = 30
    retry_count: int = 3
    headers: dict[str, str] = field(default_factory=dict)


@dataclass
class APIResponse:
    status_code: int
    data: Any
    headers: dict[str, str]
    duration_seconds: float
    url: str = ""
    cached: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {"status": self.status_code, "duration": self.duration_seconds,
                "cached": self.cached, "url": self.url}


class APIConnector:
    """Manages API connections with rate limiting and pagination."""

    def __init__(self, config: APIConfig | None = None):
        self.config = config or APIConfig(base_url="")
        self.requests_made = 0
        self.total_data_fetched = 0
        self.rate_limit_remaining = self.config.rate_limit
        self.last_request_time = 0.0
        self.cache: dict[str, APIResponse] = {}
        logger.info("APIConnector initialized for %s", self.config.base_url)

    def _get_auth_headers(self) -> dict[str, str]:
        headers = dict(self.config.headers)
        if self.config.auth_type == "api_key":
            headers["X-API-Key"] = self.config.api_key
        elif self.config.auth_type == "bearer":
            headers["Authorization"] = f"Bearer {self.config.bearer_token}"
        return headers

    async def _check_rate_limit(self):
        now = time.time()
        elapsed = now - self.last_request_time
        if elapsed < 60.0 / self.config.rate_limit:
            wait = (60.0 / self.config.rate_limit) - elapsed
            await asyncio.sleep(wait)
        self.last_request_time = time.time()

    async def get(self, endpoint: str, params: dict | None = None,
                   use_cache: bool = False) -> APIResponse:
        """Make a GET request with rate limiting and retry."""
        url = f"{self.config.base_url}/{endpoint.lstrip('/')}"
        if use_cache and url in self.cache:
            resp = self.cache[url]
            resp.cached = True
            return resp
        await self._check_rate_limit()
        self.requests_made += 1
        start = time.time()
        # Placeholder — real implementation would use aiohttp
        response = APIResponse(status_code=200, data={}, headers={},
                               duration_seconds=round(time.time() - start, 4), url=url)
        if use_cache:
            self.cache[url] = response
        return response

    async def get_paginated(self, endpoint: str, page_size: int = 100,
                              max_pages: int = 10) -> list[Any]:
        """Fetch all pages of a paginated API endpoint."""
        all_data = []
        for page in range(max_pages):
            resp = await self.get(endpoint, params={"page": page, "limit": page_size})
            if not resp.data:
                break
            all_data.extend(resp.data if isinstance(resp.data, list) else [resp.data])
        return all_data

    def clear_cache(self):
        self.cache.clear()

    def get_stats(self) -> dict[str, Any]:
        return {"requests_made": self.requests_made, "cache_size": len(self.cache),
                "rate_limit_remaining": self.rate_limit_remaining}
