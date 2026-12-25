from c29_shared.dpc_models import Coordinator, GenerationRegistration, History, HistoryCheck, Pace, PaceWrite
from fastapi import APIRouter, Depends

from .. import auth
from ..services import coordination

router = APIRouter(dependencies=[Depends(auth.require_token)])


@router.get("/v1/coordinator")
async def get_coordinator() -> Coordinator:
    return await coordination.coordinator()


@router.get("/v1/history")
async def get_history() -> History:
    return await coordination.history()


@router.get("/v1/history/check")
async def check_history() -> HistoryCheck:
    return await coordination.check()


@router.post("/internal/pace/generations")
async def register_generation(body: GenerationRegistration) -> GenerationRegistration:
    return await coordination.register(body)


@router.post("/internal/pace")
async def adjust_pace(body: PaceWrite) -> Pace:
    return await coordination.write(body)
