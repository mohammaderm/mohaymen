from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Path

from src.presentation.http.dependencies import get_city_service
from src.presentation.http.schemas.city import (
    CityCountyCodeResponse,
    CityResponse,
    CityUpsertRequest,
)
from src.services.city_service import CityService


router = APIRouter()


@router.put("/cities", response_model=CityResponse, tags=["cities"])
def upsert_city(
    payload: CityUpsertRequest,
    service: CityService = Depends(get_city_service),
) -> CityResponse:
    city = service.upsert_city(city=payload.city, county_code=payload.countyCode)
    return CityResponse(
        id=city.id,
        city=city.city,
        countyCode=city.county_code,
        create_at=city.create_at,
        update_at=city.update_at,
    )


@router.get(
    "/cities/{city}/county-code",
    response_model=CityCountyCodeResponse,
    tags=["cities"],
)
def get_city_county_code(
    city: Annotated[str, Path(min_length=1, max_length=100)],
    service: CityService = Depends(get_city_service),
) -> CityCountyCodeResponse:
    county_code = service.get_county_code(city=city)
    if county_code is None:
        raise HTTPException(status_code=404, detail="City not found")
    return CityCountyCodeResponse(countyCode=county_code)
