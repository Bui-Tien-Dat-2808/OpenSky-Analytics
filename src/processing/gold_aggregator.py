"""
Gold Layer Aggregation Engine.
Produces analytical Data Marts from cleaned Silver flight data:
- marts_air_traffic_density: Hourly flight volume, average speed and altitude per country
- marts_airline_fleet_activity: Active aircraft distribution per airline and phase of flight
- marts_anomalous_flights: Detected emergencies and abnormal vertical rates
"""

from collections import defaultdict
from typing import List, Dict, Any


def generate_air_traffic_density_mart(silver_records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Computes aggregated traffic metrics grouped by (origin_country, event_date, event_hour).
    """
    groups = defaultdict(list)

    for r in silver_records:
        country = r.get("origin_country") or "Unknown"
        date_str = r.get("event_date")
        hour = r.get("event_hour")
        groups[(country, date_str, hour)].append(r)

    mart = []
    for (country, date_str, hour), items in groups.items():
        speeds = [item["ground_speed_kmh"] for item in items if item["ground_speed_kmh"] is not None]
        alts = [item["altitude_feet"] for item in items if item["altitude_feet"] is not None]
        emergencies = sum(1 for item in items if item.get("is_emergency"))

        avg_speed = round(sum(speeds) / len(speeds), 1) if speeds else 0.0
        max_speed = round(max(speeds), 1) if speeds else 0.0
        avg_altitude = round(sum(alts) / len(alts), 0) if alts else 0.0

        mart.append({
            "origin_country": country,
            "event_date": date_str,
            "event_hour": hour,
            "total_aircraft_count": len(items),
            "airborne_aircraft_count": sum(1 for item in items if not item.get("on_ground")),
            "avg_ground_speed_kmh": avg_speed,
            "max_ground_speed_kmh": max_speed,
            "avg_altitude_feet": avg_altitude,
            "emergency_alerts_count": emergencies,
        })

    # Sort by total volume descending
    mart.sort(key=lambda x: x["total_aircraft_count"], reverse=True)
    return mart


def generate_airline_fleet_mart(silver_records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Aggregates active aircraft per airline prefix and flight phase.
    """
    groups = defaultdict(lambda: defaultdict(int))

    for r in silver_records:
        airline = r.get("airline_prefix") or "UNKNOWN"
        status = r.get("flight_status") or "UNKNOWN"
        groups[airline][status] += 1
        groups[airline]["_total"] += 1

    mart = []
    for airline, counts in groups.items():
        mart.append({
            "airline_prefix": airline,
            "total_tracked": counts["_total"],
            "cruising_count": counts.get("CRUISING", 0),
            "climbing_count": counts.get("CLIMBING", 0),
            "descending_count": counts.get("DESCENDING", 0),
            "on_ground_count": counts.get("ON_GROUND", 0),
            "level_flight_count": counts.get("LEVEL_FLIGHT", 0),
        })

    mart.sort(key=lambda x: x["total_tracked"], reverse=True)
    return mart


def generate_anomalous_flights_mart(silver_records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Detects critical flight anomalies:
    - Emergency squawk codes (7500, 7600, 7700)
    - Extreme vertical rate (< -20 m/s or > 25 m/s)
    """
    anomalies = []
    for r in silver_records:
        v_rate = r.get("vertical_rate_mps")
        is_em = r.get("is_emergency")
        reasons = []

        if is_em:
            reasons.append(f"Emergency Squawk {r.get('squawk')}")
        if v_rate is not None and v_rate < -20.0:
            reasons.append(f"Rapid Descent ({v_rate} m/s)")
        elif v_rate is not None and v_rate > 25.0:
            reasons.append(f"Extreme Climb ({v_rate} m/s)")

        if reasons:
            anomalies.append({
                "icao24": r["icao24"],
                "callsign": r["callsign"],
                "origin_country": r["origin_country"],
                "latitude": r["latitude"],
                "longitude": r["longitude"],
                "altitude_feet": r["altitude_feet"],
                "vertical_rate_mps": v_rate,
                "squawk": r["squawk"],
                "event_timestamp": r["event_timestamp"],
                "anomaly_reasons": "; ".join(reasons),
            })

    return anomalies

