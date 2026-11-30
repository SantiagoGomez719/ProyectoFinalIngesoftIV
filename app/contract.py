from datetime import datetime
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, field_validator


class Telemetry(BaseModel):
    model_config = ConfigDict(extra="forbid")

    meter_id: str = Field(min_length=1)
    transformer_id: str = Field(min_length=1)
    timestamp: datetime
    voltage_rms: float | None = None
    active_power: float | None = None
    cumulative_kwh: float | None = None
    event_code: str | None = None
    event_id: UUID = Field(default_factory=uuid4)

    @field_validator("timestamp")
    @classmethod
    def timestamp_is_local_naive(cls, value: datetime) -> datetime:
        if value.tzinfo is not None and value.utcoffset() is not None:
            raise ValueError("timestamp debe conservar la hora local sin zona horaria")
        return value


class Accepted(BaseModel):
    event_id: UUID
    status: str
