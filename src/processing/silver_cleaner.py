"""
Silver Layer Transformation Engine.
Cleans raw bronze flight events, performs deduplication, type conversions,
and enriches records with aviation domain features (flight status, speed km/h, altitude ft).
Can be run with PySpark or pure Python for lightweight batch processing.
"""

from datetime import datetime, timezone
from typing import List, Dict, Any, Optional


def classify_flight_status(on_ground: bool, vertical_rate: Optional[float], altitude: Optional[float]) -> str:
    """
    Classifies flight phase based on telemetry.
    """
    if on_ground:
        return "ON_GROUND"

    v_rate = vertical_rate if vertical_rate is not None else 0.0
    alt = altitude if altitude is not None else 0.0

    if v_rate > 1.5:
        return "CLIMBING"
    elif v_rate < -1.5:
        return "DESCENDING"
    elif alt >= 3000:
        return "CRUISING"
    else:
        return "LEVEL_FLIGHT"


def extract_airline_prefix(callsign: Optional[str]) -> str:
    """
    Extracts standard 3-character ICAO airline code from callsign (e.g. HVN123 -> HVN).
    """
    if not callsign:
        return "UNKNOWN"
    cleaned = callsign.strip().upper()
    prefix = ""
    for char in cleaned:
        if char.isalpha():
            prefix += char
            if len(prefix) == 3:
                break
        else:
            break
    return prefix if len(prefix) >= 2 else "GENERAL_AVIATION"


def clean_and_enrich_record(raw: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """
    Cleans an individual flight record and enriches with derived metrics.
    Returns None if record fails fundamental coordinates check.
    """
    lat = raw.get("latitude")
    lon = raw.get("longitude")

    # Reject missing or physically impossible coordinates
    if lat is None or lon is None:
        return None
    if not (-90.0 <= lat <= 90.0) or not (-180.0 <= lon <= 180.0):
        return None

    velocity_mps = raw.get("velocity")
    altitude_m = raw.get("baro_altitude")
    vertical_rate = raw.get("vertical_rate")
    on_ground = bool(raw.get("on_ground", False))
    time_pos = raw.get("time_position") or raw.get("last_contact") or int(datetime.now(timezone.utc).timestamp())

    # Conversions
    speed_kmh = round(velocity_mps * 3.6, 1) if velocity_mps is not None else None
    alt_feet = round(altitude_m * 3.28084, 0) if altitude_m is not None else None
    flight_status = classify_flight_status(on_ground, vertical_rate, altitude_m)
    airline_prefix = extract_airline_prefix(raw.get("callsign"))

    event_dt = datetime.fromtimestamp(time_pos, tz=timezone.utc)

    # Flag emergency transponder codes
    squawk = str(raw.get("squawk") or "")
    is_emergency = squawk in {"7500", "7600", "7700"}

    return {
        "icao24": str(raw.get("icao24")),
        "callsign": str(raw.get("callsign") or "").strip() or None,
        "airline_prefix": airline_prefix,
        "origin_country": str(raw.get("origin_country") or "Unknown"),
        "time_position": time_pos,
        "event_timestamp": event_dt.isoformat(),
        "event_date": event_dt.strftime("%Y-%m-%d"),
        "event_hour": event_dt.hour,
        "longitude": round(lon, 5),
        "latitude": round(lat, 5),
        "altitude_meters": altitude_m,
        "altitude_feet": alt_feet,
        "velocity_mps": velocity_mps,
        "ground_speed_kmh": speed_kmh,
        "vertical_rate_mps": vertical_rate,
        "true_track_deg": raw.get("true_track"),
        "flight_status": flight_status,
        "on_ground": on_ground,
        "squawk": squawk if squawk else None,
        "is_emergency": is_emergency,
    }


def process_silver_batch(raw_records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Processes a raw batch into deduplicated, enriched silver records.
    """
    seen_keys = set()
    silver_records = []

    for r in raw_records:
        cleaned = clean_and_enrich_record(r)
        if not cleaned:
            continue

        # Deduplicate by (icao24, time_position)
        key = (cleaned["icao24"], cleaned["time_position"])
        if key in seen_keys:
            continue
        seen_keys.add(key)
        silver_records.append(cleaned)

    return silver_records

