"""
Data Quality Validation Framework for OpenSky Analytics.
Provides automated quality gates, metric calculation, and anomaly detection.
Can be executed as part of Airflow DAGs or standalone CI validation.
"""

import logging
from typing import Dict, Any, List, Optional
from datetime import datetime, timezone

logger = logging.getLogger("DataQualityFramework")


class QualityGateResult:
    def __init__(self, passed: bool, score: float, violations: List[str], metrics: Dict[str, Any]):
        self.passed = passed
        self.score = score
        self.violations = violations
        self.metrics = metrics
        self.evaluated_at = datetime.now(timezone.utc).isoformat()

    def to_dict(self) -> Dict[str, Any]:
        return {
            "passed": self.passed,
            "score": round(self.score, 2),
            "violations": self.violations,
            "metrics": self.metrics,
            "evaluated_at": self.evaluated_at,
        }

    def __repr__(self) -> str:
        status = "PASSED" if self.passed else "FAILED"
        return f"<QualityGateResult: {status} (Score: {self.score:.1f}%) - Violations: {len(self.violations)}>"


class DataQualityValidator:
    """
    Evaluates Data Quality rules on PySpark DataFrames or In-Memory Record lists.
    """

    def __init__(
        self,
        max_missing_coords_pct: float = 0.05,       # Max 5% missing coordinates
        max_missing_callsign_pct: float = 0.35,     # Max 35% missing callsign (military/general aviation often omit)
        max_velocity_mps: float = 350.0,            # Max commercial velocity ~1260 km/h
        max_altitude_m: float = 20000.0,            # Max altitude ~65,000 ft
        max_duplicate_rate: float = 0.02,           # Max 2% duplicate snapshots
        max_freshness_delay_sec: int = 600,         # Data must not be older than 10 minutes
    ):
        self.max_missing_coords_pct = max_missing_coords_pct
        self.max_missing_callsign_pct = max_missing_callsign_pct
        self.max_velocity_mps = max_velocity_mps
        self.max_altitude_m = max_altitude_m
        self.max_duplicate_rate = max_duplicate_rate
        self.max_freshness_delay_sec = max_freshness_delay_sec

    def evaluate_records(self, records: List[Dict[str, Any]]) -> QualityGateResult:
        """
        Validates an in-memory batch of flight dictionary records.
        """
        total = len(records)
        if total == 0:
            return QualityGateResult(
                passed=False,
                score=0.0,
                violations=["Input dataset is completely empty"],
                metrics={"total_records": 0}
            )

        missing_coords = 0
        missing_callsign = 0
        invalid_coords = 0
        negative_velocity = 0
        excessive_velocity = 0
        excessive_altitude = 0
        seen_keys = set()
        duplicates = 0
        max_time_pos = 0

        for r in records:
            lat = r.get("latitude")
            lon = r.get("longitude")
            callsign = r.get("callsign")
            vel = r.get("velocity")
            alt = r.get("baro_altitude")
            time_pos = r.get("time_position") or 0
            icao = r.get("icao24")

            # Check coords completeness
            if lat is None or lon is None:
                missing_coords += 1
            else:
                # Check coords validity
                if not (-90.0 <= lat <= 90.0) or not (-180.0 <= lon <= 180.0):
                    invalid_coords += 1

            if not callsign or str(callsign).strip() == "":
                missing_callsign += 1

            if vel is not None:
                if vel < 0:
                    negative_velocity += 1
                elif vel > self.max_velocity_mps:
                    excessive_velocity += 1

            if alt is not None and alt > self.max_altitude_m:
                excessive_altitude += 1

            if time_pos > max_time_pos:
                max_time_pos = time_pos

            # Duplicate check on (icao24, time_position)
            if icao and time_pos:
                key = (icao, time_pos)
                if key in seen_keys:
                    duplicates += 1
                else:
                    seen_keys.add(key)

        missing_coords_rate = missing_coords / total
        missing_callsign_rate = missing_callsign / total
        duplicate_rate = duplicates / total

        now_epoch = int(datetime.now(timezone.utc).timestamp())
        freshness_lag_sec = max(0, now_epoch - max_time_pos) if max_time_pos > 0 else 999999

        violations = []
        deductions = 0.0

        if missing_coords_rate > self.max_missing_coords_pct:
            violations.append(
                f"Missing coordinates rate ({missing_coords_rate:.2%}) exceeds threshold ({self.max_missing_coords_pct:.2%})"
            )
            deductions += 25.0

        if invalid_coords > 0:
            violations.append(f"Found {invalid_coords} records with mathematically invalid latitude/longitude")
            deductions += 30.0

        if negative_velocity > 0:
            violations.append(f"Found {negative_velocity} records with negative velocity")
            deductions += 15.0

        if excessive_velocity > (total * 0.05):
            violations.append(f"Found {excessive_velocity} records exceeding physical speed limits ({self.max_velocity_mps} m/s)")
            deductions += 15.0

        if duplicate_rate > self.max_duplicate_rate:
            violations.append(f"Duplicate rate ({duplicate_rate:.2%}) exceeds threshold ({self.max_duplicate_rate:.2%})")
            deductions += 10.0

        score = max(0.0, 100.0 - deductions)
        passed = len(violations) == 0

        metrics = {
            "total_records": total,
            "missing_coords_rate": round(missing_coords_rate, 4),
            "missing_callsign_rate": round(missing_callsign_rate, 4),
            "invalid_coords_count": invalid_coords,
            "negative_velocity_count": negative_velocity,
            "excessive_velocity_count": excessive_velocity,
            "excessive_altitude_count": excessive_altitude,
            "duplicate_rate": round(duplicate_rate, 4),
            "freshness_lag_seconds": freshness_lag_sec,
        }

        return QualityGateResult(passed=passed, score=score, violations=violations, metrics=metrics)

