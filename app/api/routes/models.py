from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies.db import get_db
from app.schemas.model_catalog import AvailableModelsResponse
from app.services import model_availability_service

router = APIRouter(tags=["models"])


@router.get("/models", response_model=AvailableModelsResponse)
async def get_models(db: AsyncSession = Depends(get_db)) -> AvailableModelsResponse:
    return AvailableModelsResponse(**await model_availability_service.get_catalog(db))
