from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field


class CityUpsertRequest(BaseModel):
    model_config = ConfigDict(str_strip_whitespace=True)

    city: str = Field(min_length=1, max_length=100)
    countyCode: str = Field(min_length=1, max_length=32)


class CityResponse(BaseModel):
    id: int
    city: str
    countyCode: str
    create_at: datetime
    update_at: datetime


class CityCountyCodeResponse(BaseModel):
    countyCode: str
