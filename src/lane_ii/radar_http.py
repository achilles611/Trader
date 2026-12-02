"""BeezConsole's local, replay-only Lane II surface."""
import os
from pathlib import Path

from fastapi import FastAPI, Body, Request
from fastapi.responses import JSONResponse

from .radar import radar_snapshot
from .radar_paper import ManualPaperDesk, PaperHold


# This is the fixed loopback origin opened by beez_console.py. Never derive
# the trusted origin or owner capability from headers supplied by a browser.
BEEZ_AUTHORITY = "127.0.0.1:8090"
BEEZ_ORIGIN = f"http://{BEEZ_AUTHORITY}"


def register_radar(app: FastAPI) -> None:
    checkout = Path(__file__).resolve().parents[2]
    evidence = Path(os.environ.get("BEEZ_RADAR_EVIDENCE_ROOT") or checkout).resolve()
    desk = ManualPaperDesk(owner_token=os.environ.get("BEEZ_RADAR_OWNER_TOKEN"), origin=BEEZ_ORIGIN)

    @app.get("/api/radar")
    def snapshot() -> JSONResponse:
        return JSONResponse(radar_snapshot(evidence), headers={"Cache-Control": "no-store"})

    def manual(phase: str, request: Request, terms: dict) -> JSONResponse:
        headers = {"Cache-Control": "no-store"}
        try:
            if not request.client or request.client.host != "127.0.0.1":
                raise PaperHold("LOCAL_OPERATOR_REQUIRED", 403)
            if (request.headers.getlist("host") != [BEEZ_AUTHORITY]
                    or request.headers.getlist("origin") != [BEEZ_ORIGIN]):
                raise PaperHold("EXACT_SAME_ORIGIN_REQUIRED", 403)
            tokens = request.headers.getlist("x-beez-radar-owner")
            receipt = desk.request(phase, owner_token=tokens[0] if len(tokens) == 1 else None,
                                   origin=BEEZ_ORIGIN, payload=terms)
        except PaperHold as hold:
            return JSONResponse({"mode": "paper", "detail": hold.reason},
                                status_code=hold.status, headers=headers)
        return JSONResponse(receipt, headers=headers)

    @app.post("/api/radar/paper/prepare")
    def prepare(request: Request, terms: dict = Body(...)) -> JSONResponse:
        return manual("prepare", request, terms)

    @app.post("/api/radar/paper/confirm")
    def confirm(request: Request, terms: dict = Body(...)) -> JSONResponse:
        return manual("confirm", request, terms)
