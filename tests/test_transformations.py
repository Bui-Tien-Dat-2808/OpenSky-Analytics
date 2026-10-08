"""
Unit Tests for Silver & Gold Data Transformations.
"""

from src.processing.silver_cleaner import (
    classify_flight_status,
    extract_airline_prefix,
    clean_and_enrich_record,
    process_silver_batch,
)
from src.processing.gold_aggregator import (
    generate_air_traffic_density_mart,
    generate_airline_fleet_mart,
    generate_anomalous_flights_mart,
)


def test_classify_flight_status():
    assert classify_flight_status(True, 0.0, 0.0) == "ON_GROUND"
    assert classify_flight_status(False, 3.5, 5000.0) == "CLIMBING"
    assert classify_flight_status(False, -2.5, 4000.0) == "DESCENDING"
    assert classify_flight_status(False, 0.2, 10000.0) == "CRUISING"
    assert classify_flight_status(False, 0.0, 1500.0) == "LEVEL_FLIGHT"


def test_extract_airline_prefix():
    assert extract_airline_prefix("HVN123") == "HVN"
    assert extract_airline_prefix("AFR001") == "AFR"
    assert extract_airline_prefix("BAW88") == "BAW"
    assert extract_airline_prefix("123") == "GENERAL_AVIATION"
    assert extract_airline_prefix(None) == "UNKNOWN"


def test_clean_and_enrich_record():
    raw = {
        "icao24": "885123",
        "callsign": "HVN123",
        "origin_country": "Vietnam",
        "time_position": 1700000000,
        "longitude": 105.80,
        "latitude": 21.02,
        "baro_altitude": 10000.0,
        "velocity": 250.0,
        "vertical_rate": 0.0,
        "on_ground": False,
        "squawk": "7700",  # General emergency
    }
    enriched = clean_and_enrich_record(raw)
    assert enriched is not None
    assert enriched["ground_speed_kmh"] == 900.0  # 250 * 3.6
    assert enriched["altitude_feet"] == 32808.0  # 10000 * 3.28084 rounded
    assert enriched["is_emergency"] is True
    assert enriched["airline_prefix"] == "HVN"


def test_process_silver_batch_deduplication():
    records = [
        {"icao24": "A1", "time_position": 100, "latitude": 10.0, "longitude": 20.0},
        {"icao24": "A1", "time_position": 100, "latitude": 10.0, "longitude": 20.0},  # Duplicate
        {"icao24": "A1", "time_position": 101, "latitude": 10.1, "longitude": 20.1},
        {"icao24": "A2", "time_position": 100, "latitude": None, "longitude": 20.0},  # Missing coord
    ]
    silver = process_silver_batch(records)
    assert len(silver) == 2  # 1 duplicate dropped, 1 missing coord dropped


def test_gold_aggregation_marts():
    silver_data = [
        {
            "icao24": "A1", "callsign": "HVN1", "airline_prefix": "HVN", "origin_country": "Vietnam",
            "event_date": "2026-10-08", "event_hour": 12, "latitude": 21.0, "longitude": 105.0,
            "altitude_feet": 30000, "ground_speed_kmh": 850.0, "vertical_rate_mps": 0.0,
            "flight_status": "CRUISING", "on_ground": False, "is_emergency": False, "squawk": "1200",
            "event_timestamp": "2026-10-08T12:00:00Z"
        },
        {
            "icao24": "A2", "callsign": "HVN2", "airline_prefix": "HVN", "origin_country": "Vietnam",
            "event_date": "2026-10-08", "event_hour": 12, "latitude": 20.0, "longitude": 106.0,
            "altitude_feet": 15000, "ground_speed_kmh": 650.0, "vertical_rate_mps": -25.0,
            "flight_status": "DESCENDING", "on_ground": False, "is_emergency": True, "squawk": "7700",
            "event_timestamp": "2026-10-08T12:05:00Z"
        }
    ]

    density_mart = generate_air_traffic_density_mart(silver_data)
    assert len(density_mart) == 1
    assert density_mart[0]["total_aircraft_count"] == 2
    assert density_mart[0]["avg_ground_speed_kmh"] == 750.0
    assert density_mart[0]["emergency_alerts_count"] == 1

    fleet_mart = generate_airline_fleet_mart(silver_data)
    assert len(fleet_mart) == 1
    assert fleet_mart[0]["airline_prefix"] == "HVN"
    assert fleet_mart[0]["total_tracked"] == 2

    anomalies = generate_anomalous_flights_mart(silver_data)
    assert len(anomalies) == 1
    assert anomalies[0]["icao24"] == "A2"
    assert "Emergency Squawk 7700" in anomalies[0]["anomaly_reasons"]
    assert "Rapid Descent" in anomalies[0]["anomaly_reasons"]

