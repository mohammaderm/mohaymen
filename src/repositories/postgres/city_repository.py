from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from src.entity.city import City, NewCity

from .models import CityRecord


class PostgresCityRepository:
    def __init__(self, session: Session) -> None:
        self._session = session

    def upsert(self, city: NewCity) -> City:
        statement = insert(CityRecord).values(city=city.city, countyCode=city.county_code)
        statement = statement.on_conflict_do_update(
            constraint="uq_cities_city",
            set_={
                "countyCode": statement.excluded.countyCode,
                "update_at": func.now(),
            },
        ).returning(CityRecord)

        try:
            record = self._session.scalars(statement).one()
            self._session.commit()
        except SQLAlchemyError:
            self._session.rollback()
            raise

        return self._to_domain(record)

    def get_by_city(self, city: str) -> City | None:
        statement = select(CityRecord).where(CityRecord.city == city)
        try:
            record = self._session.scalars(statement).one_or_none()
        except SQLAlchemyError:
            self._session.rollback()
            raise

        return self._to_domain(record) if record is not None else None

    @staticmethod
    def _to_domain(record: CityRecord) -> City:
        return City(
            id=record.id,
            city=record.city,
            county_code=record.countyCode,
            create_at=record.create_at,
            update_at=record.update_at,
        )
