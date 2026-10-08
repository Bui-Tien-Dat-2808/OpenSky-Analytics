"""
Unit Tests for Pydantic Data Contract & Schemas.
"""

import pytest
from src.ingestion.models import FlightRecord


def test_flight_record_valid_parsing():
    raw_state = [
        "885123",        # 0: icao24
        "HVN123 ",       # 1: callsign
        "Vietnam",       # 2: origin_country
        1700000000,      # 3: time_position
        1700000005,      # 4: last_contact
        105.8048,        # 5: longitude
        21.0285,         # 6: latitude
        10000.0,         # 7: baro_altitude
        False,           # 8: on_ground
        230.5,           # 9: velocity
        90.0,            # 10: true_track
        0.5,             # 11: vertical_rate
        None,            # 12: sensors
        10200.0,         # 13: geo_altitude
        "1200",          # 14: squawk
        False,           # 15: spi
        0                # 16: position_source
    ]

    record = FlightRecord.from_api_state(raw_state)
    assert record.icao24 == "885123"
    assert record.callsign == "HVN123"  # Whitespace stripped
    assert record.origin_country == "Vietnam"
    assert record.latitude == 21.0285
    assert record.longitude == 105.8048
    assert record.velocity == 230.5
    assert record.on_ground is False


def test_flight_record_invalid_latitude():
    raw_state = [
        "885123", "HVN123", "Vietnam", 1700000000, 1700000005,
        105.8, 95.0,  # Latitude 95.0 is out of bounds [-90, 90]
        10000.0, False, 200.0, 0.0, 0.0, None, None, None, False, 0
    ]
    with pytest.raises(ValueError, match="Latitude 95.0 out of bounds"):
        FlightRecord.from_api_state(raw_state)


def test_flight_record_invalid_velocity():
    raw_state = [
        "885123", "HVN123", "Vietnam", 1700000000, 1700000005,
        105.8, 21.0, 10000.0, False,
        -15.0,  # Negative velocity
        0.0, 0.0, None, None, None, False, 0
    ]
    with pytest.raises(ValueError, match="Velocity -15.0 cannot be negative"):
        FlightRecord.from_api_state(raw_state)

