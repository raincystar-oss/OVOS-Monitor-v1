from __future__ import annotations

import argparse
from pathlib import Path

import uvicorn
from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from ovos_monitor.core.config import load_app_config
from ovos_monitor.core.pathing import resolve_config_path
from ovos_monitor.db import connect_sqlite, initialize_schema
from ovos_monitor.ui.service import (
    ask_question,
    get_dashboard_status,
    get_manual_url_needed,
    mark_manual_materials_not_found,
    save_manual_materials_url,
    summarize_projects,
)


class AskRequest(BaseModel):
    question: str
    top_k: int = Field(default=5, ge=1, le=20)


class SummaryRequest(BaseModel):
    limit: int = Field(default=20, ge=1, le=100)


class ManualUrlRequest(BaseModel):
    announcement_id: int = Field(ge=1)
    materials_url: str = Field(min_length=1)


class ManualNotFoundRequest(BaseModel):
    announcement_id: int = Field(ge=1)
    comment: str | None = Field(default=None, max_length=1000)


def create_app(config_path: str) -> FastAPI:
    cfg = load_app_config(resolve_config_path(config_path))
    app = FastAPI(title="OVOS Monitor UI API", version="0.1.0")

    static_dir = Path(__file__).resolve().parent / "static"
    app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

    @app.get("/")
    def index() -> FileResponse:
        return FileResponse(str(static_dir / "index.html"))

    @app.get("/api/status")
    def api_status() -> dict:
        conn = connect_sqlite(cfg.paths.sqlite_path)
        try:
            initialize_schema(conn)
            return get_dashboard_status(conn)
        finally:
            conn.close()

    @app.post("/api/ask")
    def api_ask(payload: AskRequest) -> dict:
        conn = connect_sqlite(cfg.paths.sqlite_path)
        try:
            initialize_schema(conn)
            return ask_question(conn, cfg, payload.question, top_k=payload.top_k)
        finally:
            conn.close()

    @app.post("/api/project-summary")
    def api_project_summary(payload: SummaryRequest) -> dict:
        conn = connect_sqlite(cfg.paths.sqlite_path)
        try:
            initialize_schema(conn)
            return summarize_projects(conn, cfg, limit=payload.limit)
        finally:
            conn.close()

    @app.get("/api/manual-url-needed")
    def api_manual_url_needed(limit: int = 100) -> dict:
        conn = connect_sqlite(cfg.paths.sqlite_path)
        try:
            initialize_schema(conn)
            return get_manual_url_needed(conn, limit=max(1, min(500, int(limit))))
        finally:
            conn.close()

    @app.post("/api/manual-materials-url")
    def api_manual_materials_url(payload: ManualUrlRequest) -> dict:
        conn = connect_sqlite(cfg.paths.sqlite_path)
        try:
            initialize_schema(conn)
            return save_manual_materials_url(conn, payload.announcement_id, payload.materials_url)
        finally:
            conn.close()

    @app.post("/api/manual-materials-not-found")
    def api_manual_materials_not_found(payload: ManualNotFoundRequest) -> dict:
        conn = connect_sqlite(cfg.paths.sqlite_path)
        try:
            initialize_schema(conn)
            return mark_manual_materials_not_found(conn, payload.announcement_id, payload.comment)
        finally:
            conn.close()

    return app


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="OVOS Monitor UI server")
    parser.add_argument("--config", default="config/config.yaml", help="Path to config.yaml")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    cfg_path = resolve_config_path(args.config)
    cfg = load_app_config(cfg_path)
    uvicorn.run(create_app(cfg_path), host=cfg.ui.host, port=cfg.ui.port, log_level="info")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
