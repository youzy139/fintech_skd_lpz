from __future__ import annotations

from fastapi import HTTPException, Request, WebSocket

from app.services.market import MarketService


def current_service(request: Request | WebSocket) -> MarketService:
    return request.app.state.service


def replay_manager(request: Request | WebSocket):
    manager = request.app.state.replays
    if manager is None:
        raise HTTPException(status_code=503, detail="当前服务不持有回放会话")
    return manager


def replay_session(request: Request | WebSocket, session_id: str):
    try:
        return replay_manager(request).get(session_id)
    except KeyError as error:
        raise HTTPException(status_code=404, detail=str(error)) from error
