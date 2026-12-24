from pydantic import BaseModel, Field


class StartStreamDTO(BaseModel):
    sim_id: int = Field(..., alias="simId", gt=0)
    drone_id: str | None = Field(None, alias="droneId")
    video_seconds: float | None = Field(None, alias="videoSeconds", gt=0)
    first_telemetry_seconds: float | None = Field(None, alias="firstTelemetrySeconds")

    class Config:
        populate_by_name = True


class StopStreamDTO(BaseModel):
    sim_id: int = Field(..., alias="simId", gt=0)

    class Config:
        populate_by_name = True