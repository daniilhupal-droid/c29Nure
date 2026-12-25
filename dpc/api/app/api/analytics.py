from c29_shared.dpc_models import Panel, Report, ReportJob
from fastapi import APIRouter, Depends
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from .. import auth
from ..services import panel, reports

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])


@router.post("/reports/main/refresh", response_model=ReportJob)
async def refresh_report() -> JSONResponse:
    job = await reports.refresh()
    return JSONResponse(job.model_dump(mode="json"), status_code=202)


@router.get("/reports/main")
async def get_report() -> Report:
    return await reports.report()


@router.get("/reports/main/reference")
async def get_reference() -> Report:
    return await run_in_threadpool(reports.reference)


@router.get("/panel")
async def get_panel() -> Panel:
    return await panel.stream_windows()


@router.get("/panel/batch")
async def get_panel_batch() -> Panel:
    return await panel.batch_windows()
