"""Pure geo + ETA helpers."""
import math

EARTH_KM = 6371.0088


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lng2 - lng1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * EARTH_KM * math.asin(math.sqrt(a))


ROAD_FACTOR = 1.3  # straight-line -> road distance


def eta_seconds(
    *,
    rider: tuple[float, float] | None,
    pickup: tuple[float, float],
    drop: tuple[float, float],
    picked_up: bool,
    speed_kmh: float,
    min_speed_kmh: float = 10.0,
) -> int | None:
    """Remaining time to door. Before pickup: rider->restaurant->customer; after: rider->customer."""
    if rider is None:
        return None
    speed = max(speed_kmh, min_speed_kmh)
    if picked_up:
        km = haversine_km(*rider, *drop)
    else:
        km = haversine_km(*rider, *pickup) + haversine_km(*pickup, *drop)
    return int(round(km * ROAD_FACTOR / speed * 3600))


def ewma(prev: float | None, sample: float, alpha: float = 0.3) -> float:
    return sample if prev is None else alpha * sample + (1 - alpha) * prev
