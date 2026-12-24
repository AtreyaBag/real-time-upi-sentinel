"""The review app: analysts read alerts and block, clear or escalate them."""

import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Annotated, Literal
from uuid import UUID

import psycopg
from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.encoders import jsonable_encoder
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from store import NotReady, Rejected, Store, SwitchedOff, Unavailable, lakebase_token

STATIC = Path(__file__).parent / "static"
STATUSES = Literal["OPEN", "ESCALATED", "BLOCKED", "CLEARED"]
# 503 would be the usual answer, but Databricks Apps sends a request twice more after a 503. The app
# has waited for the database by then already, so the analyst would wait three times as long.
DOWN = 500
SECURITY = {
    "Content-Security-Policy": "default-src 'self'; frame-ancestors 'self'",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "same-origin",
}
REASONS = {
    "NOT_FOUND": (404, "This alert no longer exists."),
    "CONFLICT": (409, "Someone else decided on this alert while you had it open."),
    "NO_CHANGE": (409, "This alert already has that status."),
    "NOTE_REQUIRED": (422, "Add a note to escalate an alert or to change an earlier decision."),
    "ID_REUSED": (409, "This request was already used for another decision."),
}


class Decision(BaseModel):
    decision_id: UUID
    version: int = Field(ge=0)
    decision: Literal["BLOCK", "CLEAR", "ESCALATE"]
    note: str = Field(default="", max_length=1000)


def analyst(x_forwarded_email: Annotated[str | None, Header()] = None) -> str:
    """Who is signed in. Databricks sets the header, and removes any that a browser sends."""
    who = x_forwarded_email or os.getenv("LOCAL_ANALYST")
    if not who:
        raise HTTPException(401, "You are not signed in.")
    return who


Analyst = Annotated[str, Depends(analyst)]


def create_app(store: Store) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI):
        store.open()
        yield
        store.close()

    app = FastAPI(title="UPI Sentinel review", lifespan=lifespan, docs_url=None, redoc_url=None)

    @app.middleware("http")
    async def headers(request: Request, call_next) -> Response:
        # A form on another site cannot send this header, so it cannot decide in an analyst's name
        if request.method == "POST" and request.headers.get("x-requested-with") != "review-app":
            return JSONResponse({"detail": "Decisions must come from this app."}, 403)
        response = await call_next(request)
        response.headers.update(SECURITY)
        if request.url.path.startswith("/api/"):
            response.headers["Cache-Control"] = "no-store"
        return response

    @app.exception_handler(Unavailable)
    def unavailable(*_) -> JSONResponse:
        detail = "The database is not answering. It may be asleep or restarting."
        return JSONResponse({"detail": detail, "kind": "unavailable"}, DOWN)

    @app.exception_handler(SwitchedOff)
    def switched_off(*_) -> JSONResponse:
        detail = "The database is switched off. Run the sync_review job to switch it on."
        return JSONResponse({"detail": detail, "kind": "switched_off"}, DOWN)

    @app.exception_handler(NotReady)
    def not_ready(*_) -> JSONResponse:
        detail = "No alerts have been published yet. Run the sync_review job first."
        return JSONResponse({"detail": detail, "kind": "not_ready"}, DOWN)

    @app.exception_handler(psycopg.DataError)
    def not_storable(*_) -> JSONResponse:
        return JSONResponse({"detail": "The text has a character that cannot be stored."}, 422)

    @app.get("/healthz")
    def health() -> dict:
        return {"status": "ok"}  # Says nothing about the database, so it never wakes it

    @app.get("/api/summary")
    def summary(who: Analyst) -> dict:
        return {"analyst": who, **store.summary()}

    @app.get("/api/alerts")
    def alerts(
        _: Analyst,
        status: STATUSES = "OPEN",
        severity: Literal["", "HIGH", "MEDIUM"] = "",
        pattern: str = "",
        after_score: float | None = None,
        after_id: str | None = None,
    ) -> list[dict]:
        after = (after_score, after_id) if after_score is not None and after_id else None
        return store.alerts(status, severity, pattern, after)

    @app.get("/api/alerts/{txn_id}")
    def alert(txn_id: str, _: Analyst) -> dict:
        if found := store.alert(txn_id):
            return found
        raise HTTPException(404, REASONS["NOT_FOUND"][1])

    @app.post("/api/alerts/{txn_id}/decisions")
    def decide(txn_id: str, new: Decision, who: Analyst):
        """Answers with the alert as it is now, also when the decision was refused."""
        try:
            store.decide(str(new.decision_id), txn_id, new.version, new.decision, new.note, who)
        except Rejected as refused:
            code, detail = REASONS[refused.outcome]
            body = {"detail": detail, "kind": refused.outcome.lower()}
            if code == 409:
                body["alert"] = store.alert(txn_id)
            return JSONResponse(jsonable_encoder(body), code)
        return store.alert(txn_id)

    @app.get("/")
    def page() -> FileResponse:
        return FileResponse(STATIC / "index.html")

    app.mount("/static", StaticFiles(directory=STATIC), name="static")
    return app


# The connection details are in PGHOST, PGUSER and so on, which Databricks sets for the app
app = create_app(Store(password=lakebase_token if "LAKEBASE_ENDPOINT" in os.environ else None))
