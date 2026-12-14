"""Minimal async client for the Crucible REST API, always acting as one caller."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

import httpx


class CrucibleNotFound(KeyError):
    """Crucible answered 403 or 404: the record does not exist for this caller."""


@dataclass
class Page:
    items: list[dict]
    total: int | None
    next_cursor: str | None


class CrucibleClient:
    """Calls Crucible with the caller's own credential.

    One shared httpx.AsyncClient (connection pool) is used by every caller. The
    credential goes on each request, never on the shared client.
    """

    def __init__(self, base_url: str, *, transport: httpx.AsyncBaseTransport | None = None, timeout: float = 30.0):
        self.base_url = base_url.rstrip("/")
        self._http = httpx.AsyncClient(base_url=self.base_url, transport=transport, timeout=timeout)

    async def aclose(self):
        await self._http.aclose()

    async def _get(self, credential: str | None, path: str, params: dict | None = None) -> Any:
        headers = {"Authorization": f"Bearer {credential}"} if credential else {}
        response = await self._http.get(path, params=params, headers=headers)
        if response.status_code in (403, 404):
            raise CrucibleNotFound(path)
        if response.status_code == 401:
            # Bad or expired credential. Surfaced to the Tiled caller as a 401.
            raise PermissionError(response.text)
        response.raise_for_status()
        return response.json()

    async def list_datasets(self, credential, *, offset: int, limit: int, filters: dict, include_total: bool) -> Page:
        params = {**filters, "offset": offset, "limit": limit, "include_total": str(include_total).lower(), "include_owner": "false"}
        body = await self._get(credential, "/datasets", params)
        return Page(body["items"], body.get("total"), body.get("next_cursor"))

    async def list_samples(self, credential, *, offset: int, limit: int, filters: dict, include_total: bool,
                           include_metadata: bool = False) -> Page:
        params = {**filters, "offset": offset, "limit": limit, "include_total": str(include_total).lower(),
                  "include_owner": "false", "include_metadata": str(include_metadata).lower()}
        body = await self._get(credential, "/samples", params)
        return Page(body["items"], body.get("total"), body.get("next_cursor"))

    async def get_sample(self, credential, mfid: str) -> dict:
        return await self._get(credential, f"/samples/{mfid}", {"include_metadata": "true", "include_owner": "false"})

    async def related_samples(self, credential, mfid: str, relation: str, *, limit: int) -> Page:
        """A sample's parents or children (relation "parents" or "children"), first page only."""
        body = await self._get(credential, f"/samples/{mfid}/{relation}", {"limit": limit, "offset": 0, "include_owner": "false"})
        return Page(body["items"], body.get("total"), None)

    async def search_datasets(self, credential, q: str, *, limit: int = 50) -> list[dict]:
        body = await self._get(credential, "/datasets/search", {"q": q, "limit": min(limit, 50)})
        return body["items"]

    async def search_metadata(self, credential, q: str, *, limit: int = 50) -> list[dict]:
        """Resources whose scientific metadata matches q (GET /resources/metadata/search), best first.

        Every kind of resource the caller may read, each with its resource_type: callers keep
        the kinds they want. A Crucible without this search (404) gives no metadata matches,
        so search falls back to names only.
        """
        try:
            body = await self._get(credential, "/resources/metadata/search", {"q": q, "limit": min(limit, 50)})
        except CrucibleNotFound:
            return []
        return body["items"]

    async def search_samples(self, credential, q: str, *, limit: int = 50) -> list[dict]:
        body = await self._get(credential, "/samples/search", {"q": q, "limit": min(limit, 50), "include_owner": "false"})
        return body["items"]

    async def list_projects(self, credential, *, offset: int, limit: int, filters: dict, include_total: bool) -> Page:
        """The caller's projects (all of them for a platform reader); an mfid or project_id filter finds any project."""
        params = {**filters, "offset": offset, "limit": limit, "include_total": str(include_total).lower(), "include_metadata": "true"}
        body = await self._get(credential, "/projects", params)
        return Page(body["items"], body.get("total"), body.get("next_cursor"))

    async def search_projects(self, credential, q: str, *, limit: int = 50) -> list[dict]:
        """Projects matching q by title or project_id, among all projects (not only the caller's), best first."""
        body = await self._get(credential, "/projects/search", {"q": q, "limit": min(limit, 50)})
        return body["items"]

    async def get_dataset(self, credential, mfid: str) -> dict:
        return await self._get(credential, f"/datasets/{mfid}", {"include_metadata": "true", "include_owner": "false"})

    async def list_files(self, credential, mfid: str) -> list[dict]:
        return await self._get(credential, f"/datasets/{mfid}/files")

    async def download_link(self, credential, file_mfid: str) -> tuple[str | None, int | None]:
        """Return (signed URL, seconds until it expires); (None, None) for catalog-only files."""
        body = await self._get(credential, f"/files/{file_mfid}/download_link")
        return body.get("url"), body.get("expires_in")
