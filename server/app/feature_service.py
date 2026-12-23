from __future__ import annotations

import os

from fastapi import FastAPI

from app.main import create_app
from app.services.replay_store import ReplayStore


def create_feature_app(initialize: bool = True, replay_store: ReplayStore | None = None) -> FastAPI:
    return create_app(initialize=initialize, replay_store=replay_store, title="MarketLens 特征与状态服务",
                      service_name="marketlens-feature",
                      replay_owner=os.getenv("FEATURE_REPLAY_OWNER", "true").lower() == "true")


app = create_feature_app()
