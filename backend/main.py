"""
PiFitness FastAPI Application
=============================

Main entry point for the PiFitness API backend.
Serves API endpoints and optionally serves the compiled React frontend
as static assets in production.

Endpoints:
    GET /api/health - Health check (database connectivity)
    GET /api/activities - List activities
    GET /api/activities/{id} - Get activity details
    GET /api/health/weight-targets - Get weight targets
    GET /api/health/heartrate - Get heart rate data
    GET /api/admin/tasks - List tasks
"""

import os
from datetime import datetime

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException

from pifitness.core.config import get_settings
from pifitness.segments import router as segments
from pifitness.health import router as health
from pifitness.exercises import router as exercises
from pifitness.volleyball import router as volleyball
from pifitness.admin import router as admin
from pifitness.food import router as food
from pifitness.food import food_lookup
from pifitness.music import router as music
from pifitness.activities import router as activities
from pifitness.auth import router as auth
from pifitness.config import router as config
from pifitness.tri_tip import router as tri_tip
from pifitness.scrabble.router import router as scrabble

# ---------------------------------------------------------------------------
# Application Initialization
# ---------------------------------------------------------------------------

settings = get_settings()

app = FastAPI(
    title=settings.app_name,
    version="1.0.0",
    debug=settings.debug,
)

# ---------------------------------------------------------------------------
# CORS Middleware
# ---------------------------------------------------------------------------

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Add Private Network Access header middleware
@app.middleware("http")
async def add_private_network_access_header(request: Request, call_next):
    """
    Add Access-Control-Allow-Private-Network header to allow public sites
    to access local/private network resources. This addresses the PNA
    (Private Network Access) restrictions in modern browsers.
    """
    response = await call_next(request)
    response.headers["Access-Control-Allow-Private-Network"] = "true"
    return response

# ---------------------------------------------------------------------------
# Global Error Handlers
# ---------------------------------------------------------------------------


@app.exception_handler(StarletteHTTPException)
async def http_exception_handler(request: Request, exc: StarletteHTTPException):
    """Return structured JSON for HTTP errors instead of HTML."""
    return JSONResponse(
        status_code=exc.status_code,
        content={
            "detail": exc.detail,
            "status": exc.status_code,
            "type": "HTTPException",
        },
    )


@app.exception_handler(RequestValidationError)
async def validation_exception_handler(
    request: Request, exc: RequestValidationError
):
    """Return structured JSON for Pydantic validation errors."""
    return JSONResponse(
        status_code=422,
        content={
            "detail": exc.errors(),
            "body": exc.body,
            "status": 422,
            "type": "ValidationError",
        },
    )


@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception):
    """Catch-all handler for unhandled exceptions."""
    return JSONResponse(
        status_code=500,
        content={
            "detail": "Internal server error",
            "status": 500,
            "type": "InternalServerError",
        },
    )

# ---------------------------------------------------------------------------
# API Routes
# ---------------------------------------------------------------------------

# Include API routers
app.include_router(activities)
app.include_router(config)
app.include_router(health)
app.include_router(admin)
app.include_router(music)
app.include_router(segments)
app.include_router(auth.router)
app.include_router(tri_tip)
app.include_router(volleyball)
app.include_router(exercises)
app.include_router(scrabble)

# 010-001: food API raw-JSON diagnostic proxy (dev-only viewer backend)
app.include_router(food_lookup.router)

# 010-002: food skeleton routes (Option B stubs, contract shapes)
app.include_router(food)

@app.get("/api/health")
async def health():
    """Health check endpoint that tests database connectivity."""
    try:
        from pifitness.core.db import get_conn

        conn = get_conn()
        conn.close()
        db_status = "ok"
    except Exception as e:
        db_status = f"error: {str(e)}"

    return {
        "status": "ok",
        "database": db_status,
        "timestamp": datetime.now().isoformat(),
    }

# ---------------------------------------------------------------------------
# Static File Serving (Production) - DISABLED
# ---------------------------------------------------------------------------
# Note: Static file serving is now handled by Next.js server directly.
# The nginx configuration routes /api to FastAPI and all other traffic to Next.js.

# static_dir = os.path.join(os.path.dirname(__file__), "static")
# os.makedirs(static_dir, exist_ok=True)

# Serve Next.js static assets from /_next (built by `npm run build`)
# next_static_dir = os.path.join(static_dir, "_next")
# if os.path.exists(next_static_dir):
#     app.mount("/_next", StaticFiles(directory=next_static_dir), name="_next")

# SPA fallback — serve index.html for any other route
# @app.get("/{path:path}")
# async def catch_all(path: str):
#     index_path = os.path.join(static_dir, "index.html")
#     if os.path.exists(index_path):
#         return FileResponse(index_path)
#     return {"error": "Not found"}
