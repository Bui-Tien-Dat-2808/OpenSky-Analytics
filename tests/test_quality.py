"""
Unit Tests for Data Quality Framework and Quality Gates.
"""

from src.quality.quality_checker import DataQualityValidator


def test_quality_gate_clean_data():
    records = [
        {
            "icao24": f"plane_{i}",
            "callsign": f"HVN{i}",
            "latitude": 20.0 + (i * 0.1),
            "longitude": 105.0 + (i * 0.1),
            "velocity": 250.0,
            "baro_altitude": 10000.0,
            "time_position": 1700000000 + i,
        }
        for i in range(100)
    ]

    validator = DataQualityValidator()
    result = validator.evaluate_records(records)
    assert result.passed is True
    assert result.score == 100.0
    assert len(result.violations) == 0


def test_quality_gate_corrupted_coordinates():
    # 20 records out of 100 with invalid coordinates (> 5% threshold)
    records = [
        {
            "icao24": f"plane_{i}",
            "callsign": f"HVN{i}",
            "latitude": 999.0 if i < 20 else 20.0,  # Invalid latitude
            "longitude": 105.0,
            "velocity": 250.0,
            "baro_altitude": 10000.0,
            "time_position": 1700000000 + i,
        }
        for i in range(100)
    ]

    validator = DataQualityValidator()
    result = validator.evaluate_records(records)
    assert result.passed is False
    assert result.score < 100.0
    assert any("mathematically invalid" in v for v in result.violations)


def test_quality_gate_empty_data():
    validator = DataQualityValidator()
    result = validator.evaluate_records([])
    assert result.passed is False
    assert result.score == 0.0

