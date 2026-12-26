from fastapi import Depends, Request
from sqlalchemy.orm import Session

from src.repositories.postgres.city_repository import PostgresCityRepository
from src.repositories.postgres.database import get_session
from src.services.city_service import CityService
from src.repositories.city_cache import CacheReadStatus

def get_city_service(
    request: Request,
    session: Session = Depends(get_session),
) -> CityService:
    def report_cache_status(status: CacheReadStatus) -> None:
        request.state.cache_status = status.value

    return CityService(
        PostgresCityRepository(session),
        cache=request.app.state.city_cache,
        cache_status_observer=report_cache_status,
    )