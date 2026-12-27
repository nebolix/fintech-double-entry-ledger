from pathlib import Path

from fastapi import APIRouter
from fastapi.responses import HTMLResponse

router = APIRouter(tags=["ui"])
_HTML_PATH = Path(__file__).resolve().parents[2] / "static" / "index.html"


@router.get("/ui", response_class=HTMLResponse, include_in_schema=False)
async def ledger_explorer_ui() -> HTMLResponse:
    return HTMLResponse(content=_HTML_PATH.read_text(encoding="utf-8"))
