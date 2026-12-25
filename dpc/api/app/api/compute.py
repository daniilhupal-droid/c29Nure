from typing import Annotated

from c29_shared.dpc_models import ComputeJob, ComputeRequest, Histogram
from fastapi import APIRouter, Depends, Query
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from .. import auth
from ..services import compute, histogram

router = APIRouter(prefix="/v1", dependencies=[Depends(auth.require_token)])


@router.post("/compute", response_model=ComputeJob)
async def start_compute(body: ComputeRequest) -> JSONResponse:
    job = compute.start(body)
    if body.async_:
        return JSONResponse(
            job.model().model_dump(mode="json"), status_code=202, headers={"Location": f"/v1/compute/{job.id}"}
        )
    await run_in_threadpool(job.done.wait)  # the event loop keeps serving other requests
    return JSONResponse(job.model().model_dump(mode="json"), status_code=200)


@router.get("/compute/{job_id}")
async def get_compute(job_id: str) -> ComputeJob:
    return compute.get(job_id).model()


@router.delete("/compute/{job_id}", status_code=202)
async def cancel_compute(job_id: str) -> ComputeJob:
    return compute.cancel(job_id).model()


@router.get("/histogram")
async def get_histogram(
    workers: Annotated[int, Query()] = 4, n: Annotated[int, Query(ge=1000, le=50_000_000)] = 2_000_000
) -> Histogram:
    return await run_in_threadpool(histogram.build, n, workers if workers in (1, 2, 4) else 4)
