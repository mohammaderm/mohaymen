from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class NewCity:
    city: str
    county_code: str


@dataclass(frozen=True, slots=True)
class City:
    id: int
    city: str
    county_code: str
    create_at: datetime
    update_at: datetime
