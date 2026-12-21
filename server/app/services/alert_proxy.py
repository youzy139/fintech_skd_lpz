from __future__ import annotations

import asyncio
from urllib.error import HTTPError, URLError
from urllib.request import Request as HttpRequest, urlopen

from fastapi import Request, Response

from app.core.observability import current_request_id
from app.core.auth import outgoing_auth_headers
from app.services.proxy_headers import response_headers
from app.services.remote_alert import AlertServiceError
from app.services.http_pool import PooledHttpClient

_DEFAULT_URLOPEN = urlopen
_POOL = PooledHttpClient()


async def forward_alert_request(request: Request, base_url: str, timeout_seconds: float) -> Response:
    query = f"?{request.url.query}" if request.url.query else ""
    headers = {"X-Request-ID": current_request_id(), "Accept": "application/json"}
    headers.update(outgoing_auth_headers())
    body = await request.body()
    if body:
        headers["Content-Type"] = request.headers.get("content-type", "application/json")

    def send() -> tuple[int, bytes, dict[str, str]]:
        url = base_url.rstrip("/") + request.url.path + query
        if urlopen is not _DEFAULT_URLOPEN:
            upstream = HttpRequest(url, data=body or None, headers=headers, method=request.method)
            try:
                with urlopen(upstream, timeout=timeout_seconds) as response:
                    return response.status, response.read(), response_headers(response.headers)
            except HTTPError as error:
                return error.code, error.read(), response_headers(error.headers)
            except (URLError, TimeoutError, OSError) as error:
                raise AlertServiceError("预警服务暂时不可用") from error
        try:
            status, response_header, payload = _POOL.request(
                request.method, url, headers=headers, body=body or None, timeout=timeout_seconds)
            return status, payload, response_headers(response_header)
        except (TimeoutError, OSError, ValueError) as error:
            raise AlertServiceError("预警服务暂时不可用") from error

    from app.core.executors import bounded_executor

    status, payload, headers = await asyncio.get_running_loop().run_in_executor(bounded_executor("proxy"), send)
    return Response(content=payload, status_code=status, headers=headers)
