import math

from .config import settings

EARTH_R = 6371000.0


def haversine_m(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dphi = p2 - p1
    dl = math.radians(lng2 - lng1)
    a = math.sin(dphi / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_R * math.asin(math.sqrt(a))


def travel_seconds(distance_m: float) -> float:
    """Straight-line distance -> riding time using a road-detour factor and an average speed."""
    speed_mps = settings.rider_speed_kmh / 3.6
    return distance_m * settings.road_factor / speed_mps


def compute_eta_seconds(status, rider_pos, pickup, dest, rider_assigned) -> int | None:
    """Seconds until delivery given the order stage and the rider's last known position.

    rider_pos / pickup / dest are (lat, lng) tuples; rider_pos may be None.
    """
    if status == "DELIVERED":
        return 0
    if status == "CANCELLED":
        return None
    leg_delivery = travel_seconds(haversine_m(*pickup, *dest))
    if status == "PICKED_UP":
        if rider_pos:
            return max(60, int(travel_seconds(haversine_m(*rider_pos, *dest))))
        return max(60, int(leg_delivery))
    if status == "READY" and rider_assigned and rider_pos:
        to_pickup = travel_seconds(haversine_m(*rider_pos, *pickup))
        return max(60, int(to_pickup + settings.handover_s + leg_delivery))
    if status == "READY":
        # not yet assigned: assume a short assignment + pickup wait
        return max(60, int(300 + settings.handover_s + leg_delivery))
    # PLACED / ACCEPTED: still being prepared
    return max(60, int(settings.prep_estimate_s + 300 + settings.handover_s + leg_delivery))
