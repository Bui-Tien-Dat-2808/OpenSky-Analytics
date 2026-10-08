"""
Data Contract and Pydantic Schema Models for OpenSky Analytics.
Enforces schema validation, data boundaries, and serialization.
"""

from typing import List, Optional, Any
from pydantic import BaseModel, Field, field_validator


class FlightRecord(BaseModel):
    """
    Standardized Flight Record adhering to the OpenSky Data Contract.
    """
    icao24: str = Field(..., description="Unique ICAO 24-bit address of the transponder in hex")
    callsign: Optional[str] = Field(None, description="8 character callsign, trimmed of whitespace")
    origin_country: str = Field(..., description="Country name derived from the ICAO address")
    time_position: Optional[int] = Field(None, description="Unix timestamp (seconds) for the last position update")
    last_contact: int = Field(..., description="Unix timestamp (seconds) for the last received signal")
    longitude: Optional[float] = Field(None, description="WGS-84 longitude in decimal degrees (-180 to 180)")
    latitude: Optional[float] = Field(None, description="WGS-84 latitude in decimal degrees (-90 to 90)")
    baro_altitude: Optional[float] = Field(None, description="Barometric altitude in meters")
    on_ground: bool = Field(False, description="True if aircraft is grounded")
    velocity: Optional[float] = Field(None, description="Ground speed in m/s")
    true_track: Optional[float] = Field(None, description="True track in decimal degrees clockwise from north")
    vertical_rate: Optional[float] = Field(None, description="Vertical rate in m/s")
    sensors: Optional[List[int]] = Field(None, description="IDs of receivers contributing to this state")
    geo_altitude: Optional[float] = Field(None, description="Geometric altitude in meters")
    squawk: Optional[str] = Field(None, description="Transponder code (squawk)")
    spi: bool = Field(False, description="Special purpose indicator")
    position_source: int = Field(0, description="0=ADS-B, 1=ASTERIX, 2=MLAT, 3=FLARM")

    @field_validator("callsign", mode="before")
    @classmethod
    def clean_callsign(cls, v: Any) -> Optional[str]:
        if v is None:
            return None
        cleaned = str(v).strip()
        return cleaned if cleaned else None

    @field_validator("latitude")
    @classmethod
    def validate_latitude(cls, v: Optional[float]) -> Optional[float]:
        if v is not None and not (-90.0 <= v <= 90.0):
            raise ValueError(f"Latitude {v} out of bounds [-90, 90]")
        return v

    @field_validator("longitude")
    @classmethod
    def validate_longitude(cls, v: Optional[float]) -> Optional[float]:
        if v is not None and not (-180.0 <= v <= 180.0):
            raise ValueError(f"Longitude {v} out of bounds [-180, 180]")
        return v

    @field_validator("velocity")
    @classmethod
    def validate_velocity(cls, v: Optional[float]) -> Optional[float]:
        if v is not None and v < 0:
            raise ValueError(f"Velocity {v} cannot be negative")
        return v

    @classmethod
    def from_api_state(cls, state: List[Any]) -> "FlightRecord":
        """
        Parses a 17-element OpenSky state array into a validated FlightRecord.
        """
        if len(state) < 17:
            raise ValueError(f"Invalid state vector length: expected at least 17, got {len(state)}")
        return cls(
            icao24=str(state[0]),
            callsign=state[1],
            origin_country=str(state[2]),
            time_position=state[3],
            last_contact=int(state[4]) if state[4] is not None else 0,
            longitude=float(state[5]) if state[5] is not None else None,
            latitude=float(state[6]) if state[6] is not None else None,
            baro_altitude=float(state[7]) if state[7] is not None else None,
            on_ground=bool(state[8]),
            velocity=float(state[9]) if state[9] is not None else None,
            true_track=float(state[10]) if state[10] is not None else None,
            vertical_rate=float(state[11]) if state[11] is not None else None,
            sensors=state[12] if isinstance(state[12], list) else None,
            geo_altitude=float(state[13]) if state[13] is not None else None,
            squawk=str(state[14]) if state[14] is not None else None,
            spi=bool(state[15]),
            position_source=int(state[16]) if state[16] is not None else 0,
        )


class IngestionBatchSummary(BaseModel):
    """Metrics summary for an API poller cycle."""
    snapshot_timestamp: int
    raw_states_count: int
    valid_records_count: int
    invalid_records_count: int
    published_count: int
    dropped_no_coords_count: int

