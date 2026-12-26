from sqlalchemy import String, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column

from ..database import Base


class CityRecord(Base):
    __tablename__ = "cities"
    __table_args__ = (UniqueConstraint("city", name="uq_cities_city"),)

    city: Mapped[str] = mapped_column(String(100), nullable=False)
    countyCode: Mapped[str] = mapped_column(String(32), nullable=False)
