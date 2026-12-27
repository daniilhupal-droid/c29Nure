from typing import Annotated

from c29_shared.dpc_models import ComputeJob, ComputeRequest, Histogram, Workers
from fastapi import APIRouter, Depends, Query
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from .. import auth
from ..services import compute, histogram

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])


@router.post("/compute", response_model=ComputeJob, response_model_exclude_none=True)
async def start_compute(body: ComputeRequest) -> JSONResponse:
    job = compute.start(body)
    if body.async_:
        return JSONResponse(
            job.model().model_dump(mode="json"), status_code=202, headers={"Location": f"/v1/compute/{job.id}"}
        )
    await run_in_threadpool(job.done.wait)  # the event loop keeps serving other requests
    return JSONResponse(job.model().model_dump(mode="json"), status_code=200)


@router.get("/compute/{job_id}", response_model_exclude_none=True)
async def get_compute(job_id: str) -> ComputeJob:
    return compute.get(job_id).model()


@router.delete("/compute/{job_id}", status_code=202, response_model_exclude_none=True)
async def cancel_compute(job_id: str) -> ComputeJob:
    return compute.cancel(job_id).model()


@router.get("/histogram", response_model_exclude_none=True)
async def get_histogram(
    workers: Annotated[Workers, Query()] = Workers.integer_4, n: Annotated[int, Query(ge=1000, le=50_000_000)] = 2_000_000
) -> Histogram:
    return await run_in_threadpool(histogram.build, n, int(workers))
