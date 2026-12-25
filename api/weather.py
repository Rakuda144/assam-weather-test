try:
    import truststore
    truststore.inject_into_ssl()
except ImportError:
    pass

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler
from pathlib import Path
from urllib.parse import parse_qs, urlparse
import json
import math
import requests
from requests.adapters import HTTPAdapter
import urllib3
from urllib3.util.retry import Retry

urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)

# Default: Sivasagar, Assam
DEFAULT_LAT = 26.9826
DEFAULT_LON = 94.6425
IST = timezone(timedelta(hours=5, minutes=30))
HTTP_TIMEOUT = (6, 15)

LOCAL_STATION_MAX_KM = 25.0
CITY_FORECAST_MAX_KM = 55.0
STATION_STALE_MINUTES = 180

# Verified IMD WIS 2.0 SYNOP observatories across Assam (auto-sorted by proximity)
ASSAM_STATIONS = [
    ("Jorhat", "0-20000-0-42423", 26.75, 94.21),
    ("Dibrugarh / Mohanbari", "0-20000-0-42314", 27.48, 95.02),
    ("North Lakhimpur", "0-20000-0-42309", 27.23, 94.12),
    ("Golaghat", "0-20000-0-42420", 26.51, 93.96),
    ("Tezpur", "0-20000-0-42415", 26.62, 92.78),
    ("Guwahati", "0-20000-0-42410", 26.10, 91.59),
    ("Goalpara", "0-20000-0-42407", 26.17, 90.62),
    ("Dhubri", "0-20000-0-42404", 26.02, 89.99),
    ("Silchar", "0-20000-0-42619", 24.82, 92.78),
]

WIS2BOX_URL = (
    "https://wis2box.imd.gov.in/oapi/collections/"
    "urn:wmo:md:in-imd:surface-based-observations.synop/items"
)
CITY_WEATHER_URL = "https://city.imd.gov.in/api/cityweather.php"
RTBC_URL = "https://mausamgram.imd.gov.in/rtbc_proxy.php"
MME_FORECAST_URL = "https://mausamgram.imd.gov.in/test4_mme.php"
WARNINGS_URL = "https://mausamgram.imd.gov.in/imd_warnings.php"
OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
NOMINATIM_REVERSE_URL = "https://nominatim.openstreetmap.org/reverse"
NOMINATIM_SEARCH_URL = "https://nominatim.openstreetmap.org/search"

FORECAST_MODES = {
    "1hr": {"label": "1-hr (1.5 days)", "suffix": "1hr_0p125", "step_hours": 1, "days": 2},
    "3hr": {"label": "3-hr (5 days)", "suffix": "3hr_0p125", "step_hours": 3, "days": 5},
    "6hr": {"label": "6-hr (10 days)", "suffix": "6hr_0p125", "step_hours": 6, "days": 10},
}

IMD_COLOR_MAP = {
    1: ("RED", "Take Action"),
    2: ("ORANGE", "Be Prepared"),
    3: ("YELLOW", "Watch / Be Updated"),
    4: ("GREEN", "No Warning"),
}


def build_session() -> requests.Session:
    retry_cfg = Retry(
        total=2,
        connect=2,
        read=1,
        backoff_factor=0.5,
        status_forcelist=[429, 500, 502, 503, 504],
    )
    adapter = HTTPAdapter(max_retries=retry_cfg)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    session.headers.update({"User-Agent": "AssamIMDWeatherDashboard/1.0 (+https://github.com)"})
    return session


def safe_get_json(session: requests.Session, url: str, params: dict, timeout=HTTP_TIMEOUT):
    try:
        resp = session.get(url, params=params, timeout=timeout, verify=True)
    except requests.exceptions.SSLError:
        resp = session.get(url, params=params, timeout=timeout, verify=False)
    resp.raise_for_status()
    return resp.json()


def snap_0125(coord: float) -> float:
    return round(coord * 8) / 8


def clean_num(val) -> float | None:
    if val is None or val in ("", "NaN", "NA", "N/A", "-"):
        return None
    try:
        num = float(val)
        return None if math.isnan(num) else num
    except (TypeError, ValueError):
        return None


def clean_temp(val) -> float | None:
    num = clean_num(val)
    if num is None or num < -30.0 or num > 60.0:
        return None
    return round(num, 1)


def clamp_pct(val: float | None) -> float | None:
    if val is None:
        return None
    return round(max(0.0, min(100.0, val)), 1)


def calc_rh(temp_c: float | None, dew_c: float | None) -> float | None:
    if temp_c is None or dew_c is None:
        return None
    a, b = 17.625, 243.04
    return clamp_pct(100.0 * math.exp((a * dew_c) / (b + dew_c) - (a * temp_c) / (b + temp_c)))


def clean_weather_text(raw: str | None) -> str | None:
    if not raw:
        return None
    if "NO SIGNIFICANT PHENOMENON" in raw.upper():
        return "Fair / Clear"
    return raw.title()


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return round(2 * r * math.asin(math.sqrt(a)), 1)


def format_nominatim_label(addr: dict, fallback: str) -> tuple[str, str, str]:
    locality = (
        addr.get("town")
        or addr.get("city")
        or addr.get("village")
        or addr.get("suburb")
        or addr.get("municipality")
        or addr.get("hamlet")
        or addr.get("neighbourhood")
        or ""
    ).strip()

    district = (addr.get("state_district") or addr.get("county") or "").strip()
    for suffix in (" district", " District", " Subdivision", " subdivision"):
        if district.endswith(suffix):
            district = district[: -len(suffix)].strip()

    state = (addr.get("state") or "").strip()

    if locality and district and locality.lower() != district.lower():
        label = f"{locality}, {district}"
    elif locality and state:
        label = f"{locality}, {state}"
    elif district and state:
        label = f"{district}, {state}"
    else:
        label = locality or district or fallback

    return label, locality, district


def reverse_geocode(lat: float, lon: float) -> dict:
    session = build_session()
    data = safe_get_json(
        session,
        NOMINATIM_REVERSE_URL,
        {
            "lat": lat,
            "lon": lon,
            "format": "jsonv2",
            "addressdetails": 1,
            "zoom": 14,
            "accept-language": "en",
        },
    )
    addr = data.get("address", {}) if isinstance(data, dict) else {}
    label, locality, district = format_nominatim_label(addr, f"{lat:.3f}, {lon:.3f}")
    return {
        "label": label,
        "locality": locality,
        "district": district,
        "state": addr.get("state", ""),
        "lat": lat,
        "lon": lon,
    }


def search_assam_places(query: str) -> list[dict]:
    q = query.strip()
    if len(q) < 2:
        return []
    session = build_session()
    full_q = q if "assam" in q.lower() else f"{q}, Assam, India"
    results = safe_get_json(
        session,
        NOMINATIM_SEARCH_URL,
        {
            "q": full_q,
            "format": "jsonv2",
            "addressdetails": 1,
            "limit": 6,
            "countrycodes": "in",
            "viewbox": "89.6,28.1,96.1,24.0",
            "bounded": 1,
            "accept-language": "en",
        },
    )
    if not isinstance(results, list):
        return []

    seen = set()
    cleaned = []
    for item in results:
        addr = item.get("address", {}) or {}
        lat = clean_num(item.get("lat"))
        lon = clean_num(item.get("lon"))
        if lat is None or lon is None:
            continue
        name = (item.get("name") or "").strip()
        label, locality, district = format_nominatim_label(addr, name or q)
        if name and district and name.lower() != district.lower() and name.lower() not in label.lower():
            label = f"{name}, {district}"
        key = label.lower()
        if key in seen:
            continue
        seen.add(key)
        cleaned.append({
            "label": label,
            "district": district or "Assam",
            "lat": round(lat, 5),
            "lon": round(lon, 5),
        })
    return cleaned


def fetch_live_station(lat: float, lon: float) -> dict | None:
    session = build_session()
    now_utc = datetime.now(timezone.utc)
    ordered = sorted(ASSAM_STATIONS, key=lambda s: haversine_km(lat, lon, s[2], s[3]))

    # Check the 4 nearest Assam observatories to balance coverage and response speed
    for label, wigos_id, s_lat, s_lon in ordered[:4]:
        try:
            payload = safe_get_json(
                session,
                WIS2BOX_URL,
                {
                    "wigos_station_identifier": wigos_id,
                    "sortby": "-reportTime",
                    "limit": 120,
                    "f": "json",
                },
            )
            features = payload.get("features", []) if isinstance(payload, dict) else []
        except (requests.RequestException, ValueError):
            continue

        if not features:
            continue

        by_report = defaultdict(dict)
        recent_min, recent_max, recent_rain = None, None, None
        for feat in features:
            p = feat.get("properties", {})
            rtime, name = p.get("reportTime"), p.get("name", "")
            val, desc = p.get("value"), p.get("description")
            if not rtime or not name:
                continue
            if recent_min is None and name.startswith("minimum_temperature") and val is not None:
                recent_min = clean_temp(val)
            if recent_max is None and name.startswith("maximum_temperature") and val is not None:
                recent_max = clean_temp(val)
            if recent_rain is None and name.startswith("total_precipitation") and val is not None:
                recent_rain = clean_num(val)
            if name not in by_report[rtime]:
                by_report[rtime][name] = val if val is not None else desc

        if not by_report:
            continue

        latest_time = sorted(by_report.keys(), reverse=True)[0]
        try:
            latest_dt_utc = datetime.fromisoformat(latest_time.replace("Z", "+00:00"))
        except ValueError:
            continue
        if now_utc - latest_dt_utc > timedelta(hours=48):
            continue

        latest = by_report[latest_time]
        temp = clean_temp(latest.get("air_temperature"))
        dew = clean_temp(latest.get("dewpoint_temperature"))
        wind_ms = clean_num(latest.get("wind_speed"))
        dist_km = haversine_km(lat, lon, s_lat, s_lon)
        age_minutes = max(0, int((now_utc - latest_dt_utc).total_seconds() // 60))

        return {
            "station_name": label,
            "station_id": wigos_id.split("-")[-1],
            "wigos_id": wigos_id,
            "distance_km": dist_km,
            "is_local": dist_km <= LOCAL_STATION_MAX_KM,
            "age_minutes": age_minutes,
            "is_stale": age_minutes > STATION_STALE_MINUTES,
            "observed_iso": latest_dt_utc.astimezone(IST).isoformat(),
            "observed_ist": latest_dt_utc.astimezone(IST).strftime("%Y-%m-%d %I:%M %p IST"),
            "temp_c": temp,
            "dewpoint_c": dew,
            "humidity_pct": calc_rh(temp, dew),
            "weather": clean_weather_text(latest.get("present_weather")),
            "visibility_m": clean_num(latest.get("horizontal_visibility")),
            "wind_kmh": round(wind_ms * 3.6, 1) if wind_ms is not None else None,
            "wind_deg": clean_num(latest.get("wind_direction")),
            "pressure_hpa": clean_num(latest.get("pressure_reduced_to_mean_sea_level")),
            "rain_recent_mm": recent_rain,
            "last_24h_min_c": recent_min,
            "last_24h_max_c": recent_max,
        }
    return None


def fetch_imd_city_forecast(lat: float, lon: float) -> dict | None:
    """Fetch IMD's official forecaster-calibrated 7-day city forecast for the nearest Assam station."""
    ordered = sorted(ASSAM_STATIONS, key=lambda s: haversine_km(lat, lon, s[2], s[3]))
    label, wigos_id, s_lat, s_lon = ordered[0]
    dist_km = haversine_km(lat, lon, s_lat, s_lon)
    if dist_km > CITY_FORECAST_MAX_KM:
        return None

    wmo_id = wigos_id.split("-")[-1]
    session = build_session()
    try:
        raw = safe_get_json(session, CITY_WEATHER_URL, {"id": wmo_id}, timeout=(5, 10))
    except (requests.RequestException, ValueError):
        return None

    item = raw[0] if isinstance(raw, list) and raw else (raw if isinstance(raw, dict) else None)
    if not isinstance(item, dict):
        return None

    # IMD JSON keys occasionally vary in casing (e.g. Min_temp vs Min_Temp)
    lower_map = {str(k).strip().lower(): v for k, v in item.items()}

    def pick(*keys: str):
        for k in keys:
            val = lower_map.get(k)
            if val not in (None, "", "NA", "N/A", "-"):
                return val
        return None

    date_raw = str(pick("date") or "").strip()
    base_date = None
    for fmt in ("%Y-%m-%d", "%d-%m-%Y", "%Y/%m/%d"):
        try:
            base_date = datetime.strptime(date_raw[:10], fmt).date()
            break
        except ValueError:
            continue
    if base_date is None:
        base_date = datetime.now(IST).date()

    obs_max = clean_temp(pick("today_max_temp"))
    obs_min = clean_temp(pick("today_min_temp"))

    days = {}
    day1_max = clean_temp(pick("todays_forecast_max_temp", "day_1_max_temp"))
    if day1_max is None:
        day1_max = obs_max
    day1_min = clean_temp(pick("todays_forecast_min_temp", "day_1_min_temp"))
    if day1_min is None:
        day1_min = obs_min
    if day1_max is not None and day1_min is not None and day1_min <= day1_max:
        days[base_date.isoformat()] = {
            "max_c": day1_max,
            "min_c": day1_min,
            "forecast": pick("todays_forecast", "day_1_forecast"),
        }

    for n in range(2, 8):
        d_max = clean_temp(pick(f"day_{n}_max_temp"))
        d_min = clean_temp(pick(f"day_{n}_min_temp"))
        if d_max is not None and d_min is not None and d_min <= d_max:
            d_iso = (base_date + timedelta(days=n - 1)).isoformat()
            days[d_iso] = {
                "max_c": d_max,
                "min_c": d_min,
                "forecast": pick(f"day_{n}_forecast"),
            }

    if not days:
        return None

    return {
        "station_name": label,
        "station_id": wmo_id,
        "distance_km": dist_km,
        "source": "IMD City Weather Forecast",
        "base_date": base_date.isoformat(),
        "observed_max_c": obs_max,
        "observed_min_c": obs_min,
        "days": days,
    }


def calibrate_forecast_with_official(fcst: dict, official_daily: dict | None) -> None:
    """Anchor full-day IMD MME curves to IMD's official calibrated daily High/Low."""
    if not fcst or not fcst.get("is_imd") or not official_daily:
        return
    official_days = official_daily.get("days") or {}
    if not official_days:
        return

    by_date = defaultdict(list)
    for step in fcst.get("steps") or []:
        if step.get("temp_c") is not None:
            by_date[step["date"]].append(step)

    calibrated_any = False
    for date_str, day_steps in by_date.items():
        target = official_days.get(date_str)
        if not target:
            continue

        # Only rescale dates with full diurnal coverage (morning trough + afternoon peak)
        has_morning = any(s["hour"] <= 7 for s in day_steps)
        has_afternoon = any(12 <= s["hour"] <= 16 for s in day_steps)
        if not (has_morning and has_afternoon):
            continue

        raw_vals = [s["temp_c"] for s in day_steps]
        raw_min, raw_max = min(raw_vals), max(raw_vals)
        raw_span = raw_max - raw_min
        if raw_span < 3.0:
            continue

        cal_min, cal_max = target["min_c"], target["max_c"]
        cal_span = cal_max - cal_min
        if cal_span < 1.0:
            continue

        for s in day_steps:
            raw_t = s["temp_c"]
            frac = (raw_t - raw_min) / raw_span
            mapped = cal_min + frac * cal_span
            delta = max(-5.0, min(5.0, mapped - raw_t))
            s["raw_temp_c"] = raw_t
            s["temp_c"] = round(raw_t + delta, 1)
        calibrated_any = True

    if calibrated_any:
        fcst["calibrated_with_imd_city"] = True
        fcst["calibration_station"] = official_daily["station_name"]
        fcst["calibration_distance_km"] = official_daily["distance_km"]


def fetch_rtma_temp(lat: float, lon: float) -> dict | None:
    session = build_session()
    lat_g, lon_g = snap_0125(lat), snap_0125(lon)
    today_utc = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

    for day_offset in (0, 1, 2):
        run_utc = today_utc - timedelta(days=day_offset)
        try:
            data = safe_get_json(
                session,
                RTBC_URL,
                {
                    "lat": lat_g,
                    "lon": lon_g,
                    "date": run_utc.strftime("%Y%m%d"),
                    "fcst_ic_utc": "00",
                },
            )
        except (requests.RequestException, ValueError):
            continue

        if not isinstance(data, dict):
            continue

        valid_pairs = [
            (int(h), clean_temp(t))
            for h, t in zip(data.get("rtmahours") or [], data.get("rtmatemp") or [])
            if clean_temp(t) is not None
        ]
        if not valid_pairs:
            continue

        latest_hr, latest_temp = valid_pairs[-1]
        latest_dt_ist = (run_utc + timedelta(hours=latest_hr)).astimezone(IST)
        return {
            "grid_lat": lat_g,
            "grid_lon": lon_g,
            "latest_iso": latest_dt_ist.isoformat(),
            "latest_ist": latest_dt_ist.strftime("%Y-%m-%d %I:%M %p IST"),
            "latest_temp_c": latest_temp,
            "today_series": [
                {
                    "time_ist": (run_utc + timedelta(hours=h)).astimezone(IST).strftime("%I:%M %p"),
                    "temp_c": t,
                }
                for h, t in valid_pairs
            ],
        }
    return None


def fetch_district_warnings(lat: float, lon: float) -> dict:
    session = build_session()
    raw = safe_get_json(session, WARNINGS_URL, {"lat": lat, "lon": lon})
    if not isinstance(raw, dict):
        raise ValueError("Unexpected response from IMD warnings endpoint")

    base_date_str = raw.get("date")
    utc_hour = raw.get("utc", 0)
    try:
        issued_utc = datetime.strptime(base_date_str, "%Y-%m-%d").replace(hour=int(utc_hour), tzinfo=timezone.utc)
        base_date = issued_utc.date()
        issued_ist = issued_utc.astimezone(IST).strftime("%Y-%m-%d %I:%M %p IST")
    except (TypeError, ValueError):
        base_date, issued_ist = None, f"{base_date_str} ({utc_hour} UTC)"

    decoded = []
    warnings_obj = raw.get("warnings") or {}
    for day_key in sorted(warnings_obj.keys(), key=lambda k: int(k) if str(k).isdigit() else 99):
        w = warnings_obj[day_key] or {}
        code = w.get("imd_color_code")
        color_name, action = IMD_COLOR_MAP.get(code, (f"CODE_{code}", "Unknown"))
        valid_date = (
            (base_date + timedelta(days=int(day_key) - 1)).isoformat()
            if base_date and str(day_key).isdigit()
            else f"Day {day_key}"
        )
        decoded.append({
            "day": int(day_key) if str(day_key).isdigit() else day_key,
            "date": valid_date,
            "color": color_name,
            "action": action,
            "label": w.get("label"),
            "text": w.get("text"),
            "codes": w.get("codes"),
        })

    return {
        "district": raw.get("district"),
        "issued_ist": issued_ist,
        "found": raw.get("found", False),
        "days": decoded,
    }


def fetch_open_meteo_fallback(session: requests.Session, lat: float, lon: float, mode: str) -> dict:
    cfg = FORECAST_MODES[mode]
    step_hours = cfg["step_hours"]

    payload = safe_get_json(
        session,
        OPEN_METEO_URL,
        {
            "latitude": lat,
            "longitude": lon,
            "hourly": (
                "temperature_2m,precipitation,relative_humidity_2m,"
                "cloud_cover,wind_speed_10m,wind_gusts_10m,wind_direction_10m,shortwave_radiation"
            ),
            "models": "ecmwf_ifs025",
            "forecast_days": cfg["days"],
            "timezone": "Asia/Kolkata",
        },
    )
    hourly = payload.get("hourly", {}) if isinstance(payload, dict) else {}
    times = hourly.get("time", [])

    def get_hourly(key: str, idx: int) -> float | None:
        arr = hourly.get(key, [])
        return clean_num(arr[idx]) if idx < len(arr) else None

    steps = []
    for i in range(0, len(times), step_hours):
        dt = datetime.fromisoformat(times[i]).replace(tzinfo=IST)
        rain_slice = [clean_num(v) or 0.0 for v in hourly.get("precipitation", [])[i : i + step_hours]]
        steps.append({
            "iso_ist": dt.isoformat(),
            "date": dt.strftime("%Y-%m-%d"),
            "hour": dt.hour,
            "time_ist": dt.strftime("%Y-%m-%d %I:%M %p"),
            "short_time": format_short_time(dt),
            "temp_c": get_hourly("temperature_2m", i),
            "rain_mm": round(sum(rain_slice), 2),
            "rh_pct": clamp_pct(get_hourly("relative_humidity_2m", i)),
            "cloud_pct": clamp_pct(get_hourly("cloud_cover", i)),
            "wind_kmh": get_hourly("wind_speed_10m", i),
            "gust_kmh": get_hourly("wind_gusts_10m", i),
            "wind_deg": get_hourly("wind_direction_10m", i),
            "solar_wm2": get_hourly("shortwave_radiation", i),
        })

    return {
        "mode": mode,
        "label": cfg["label"],
        "source": "Open-Meteo ECMWF fallback (IMD table unavailable)",
        "is_imd": False,
        "has_bias_correction": False,
        "grid_lat": round(lat, 3),
        "grid_lon": round(lon, 3),
        "model_run_ist": datetime.now(IST).strftime("%Y-%m-%d %I:%M %p IST"),
        "steps": steps,
    }


def format_short_time(dt: datetime) -> str:
    h = dt.hour % 12 or 12
    ampm = "AM" if dt.hour < 12 else "PM"
    return f"{h}:{dt.minute:02d} {ampm}" if dt.minute else f"{h} {ampm}"


def fetch_forecast(lat: float, lon: float, mode: str = "3hr", allow_fallback: bool = True) -> dict:
    session = build_session()
    cfg = FORECAST_MODES[mode]
    step_hours = cfg["step_hours"]
    lat_g, lon_g = snap_0125(lat), snap_0125(lon)
    today_utc = datetime.now(timezone.utc).replace(hour=0, minute=0, second=0, microsecond=0)

    last_err = None
    for day_offset in (0, 1, 2):
        run_utc = today_utc - timedelta(days=day_offset)
        date_param = f"{run_utc.strftime('%Y%m%d%H')}_{cfg['suffix']}"
        try:
            data = safe_get_json(
                session,
                MME_FORECAST_URL,
                {"lat_gfs": lat_g, "lon_gfs": lon_g, "date": date_param},
            )
        except (requests.RequestException, ValueError) as exc:
            last_err = f"{date_param}: {exc}"
            continue

        if not isinstance(data, dict) or "error" in data:
            err_msg = data.get("error", "unexpected response") if isinstance(data, dict) else "non-dict JSON"
            last_err = f"{date_param}: {str(err_msg).splitlines()[0]}"
            continue

        temps = data.get("temp_bc") or data.get("temp") or []
        if not any(clean_num(v) is not None for v in temps):
            last_err = f"{date_param}: all NaN"
            continue

        n_steps = max(len(data.get(k, [])) for k in ("temp_bc", "temp", "apcp", "rh"))
        steps = []
        bc_count = 0
        for i in range(n_steps):
            def get_at(key: str) -> float | None:
                arr = data.get(key, [])
                return clean_num(arr[i]) if i < len(arr) else None

            t_bc, t_raw, rain = get_at("temp_bc"), get_at("temp"), get_at("apcp")
            if t_bc is None and t_raw is None and rain is None:
                continue

            if t_bc is not None:
                bc_count += 1
            t_val = t_bc if t_bc is not None else t_raw

            wspd, gust = get_at("wspd"), get_at("gust")
            valid_ist = (run_utc + timedelta(hours=step_hours * i)).astimezone(IST)
            steps.append({
                "iso_ist": valid_ist.isoformat(),
                "date": valid_ist.strftime("%Y-%m-%d"),
                "hour": valid_ist.hour,
                "time_ist": valid_ist.strftime("%Y-%m-%d %I:%M %p"),
                "short_time": format_short_time(valid_ist),
                "temp_c": round(t_val, 1) if t_val is not None else None,
                "rain_mm": round(rain, 2) if rain is not None else 0.0,
                "rh_pct": clamp_pct(get_at("rh")),
                "cloud_pct": clamp_pct(get_at("tcdc")),
                "wind_kmh": round(wspd * 3.6, 1) if wspd is not None else None,
                "gust_kmh": round(gust * 3.6, 1) if gust is not None else None,
                "wind_deg": get_at("wdir"),
                "solar_wm2": get_at("ghi"),
            })

        return {
            "mode": mode,
            "label": cfg["label"],
            "source": "IMD MausamGram MME",
            "is_imd": True,
            "has_bias_correction": bc_count > 0,
            "grid_lat": lat_g,
            "grid_lon": lon_g,
            "model_run_ist": run_utc.astimezone(IST).strftime("%Y-%m-%d %I:%M %p IST"),
            "steps": steps,
            "fallback_reason": last_err,
        }

    if allow_fallback:
        fallback = fetch_open_meteo_fallback(session, lat, lon, mode)
        fallback["imd_error"] = last_err
        return fallback

    raise RuntimeError(f"IMD {mode} forecast unavailable ({last_err})")


def safe_future(fut, label: str, errors: list[str]):
    try:
        return fut.result()
    except Exception as exc:
        errors.append(f"{label}: {exc}")
        return None


def build_weather_payload(lat: float, lon: float, mode: str, allow_fallback: bool, forecast_only: bool) -> dict:
    errors: list[str] = []
    if mode == "default":
        modes_to_fetch = ["1hr", "3hr"]
    elif mode == "all":
        modes_to_fetch = ["1hr", "3hr", "6hr"]
    else:
        modes_to_fetch = [mode]

    with ThreadPoolExecutor(max_workers=7) as pool:
        fcst_futs = {
            m: pool.submit(fetch_forecast, lat, lon, m, allow_fallback)
            for m in modes_to_fetch
        }
        city_fut = pool.submit(fetch_imd_city_forecast, lat, lon)

        if not forecast_only:
            live_fut = pool.submit(fetch_live_station, lat, lon)
            rtma_fut = pool.submit(fetch_rtma_temp, lat, lon)
            warn_fut = pool.submit(fetch_district_warnings, lat, lon)

        forecasts = {}
        for m, fut in fcst_futs.items():
            res = safe_future(fut, f"forecast_{m}", errors)
            if res is not None:
                forecasts[m] = res

        official_daily = safe_future(city_fut, "official_daily_forecast", errors)
        if official_daily:
            for fcst in forecasts.values():
                calibrate_forecast_with_official(fcst, official_daily)

        payload = {
            "fetched_at_ist": datetime.now(IST).strftime("%Y-%m-%d %I:%M %p IST"),
            "requested_coords": {"lat": lat, "lon": lon},
            "forecasts": forecasts,
            "official_daily_forecast": official_daily,
            "errors": errors,
        }

        if not forecast_only:
            payload["live_station_observation"] = safe_future(live_fut, "live_station", errors)
            payload["rtma_grid_temp"] = safe_future(rtma_fut, "rtma_grid_temp", errors)
            payload["district_warnings"] = safe_future(warn_fut, "district_warnings", errors)

    return payload


class handler(BaseHTTPRequestHandler):
    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type")
        self.end_headers()

    def do_GET(self):
        qs = parse_qs(urlparse(self.path).query)

        def param(name: str, default: str = "") -> str:
            return qs.get(name, [default])[0].strip()

        action = param("action", "weather").lower()

        if action == "search":
            q = param("q", "")
            try:
                places = search_assam_places(q)
                self._send_json({"results": places}, status=200, cache_seconds=86400)
            except Exception as exc:
                self._send_json({"results": [], "error": str(exc)}, status=200, cache_seconds=0)
            return

        try:
            lat = float(param("lat", str(DEFAULT_LAT)))
            lon = float(param("lon", str(DEFAULT_LON)))
            if not (-90 <= lat <= 90 and -180 <= lon <= 180):
                raise ValueError("Coordinates out of range")
        except ValueError as exc:
            self._send_json({"error": f"Invalid lat/lon: {exc}"}, status=400, cache_seconds=0)
            return

        if action == "reverse":
            try:
                place = reverse_geocode(lat, lon)
                self._send_json(place, status=200, cache_seconds=86400)
            except Exception as exc:
                self._send_json(
                    {"label": f"{lat:.3f}, {lon:.3f}", "lat": lat, "lon": lon, "error": str(exc)},
                    status=200,
                    cache_seconds=0,
                )
            return

        mode = param("mode", "default").lower()
        if mode not in ("default", "1hr", "3hr", "6hr", "all"):
            self._send_json({"error": "Invalid mode"}, status=400, cache_seconds=0)
            return

        allow_fallback = param("fallback", "1") not in ("0", "false", "no")
        forecast_only = param("forecast_only", "0") in ("1", "true", "yes")
        nocache = param("nocache", "0") in ("1", "true", "yes")

        payload = build_weather_payload(lat, lon, mode, allow_fallback, forecast_only)
        self._send_json(payload, status=200, cache_seconds=0 if nocache else 600)

    def _send_json(self, obj: dict, status: int = 200, cache_seconds: int = 600):
        body = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        if cache_seconds <= 0 or status != 200:
            self.send_header("Cache-Control", "no-store")
        else:
            self.send_header(
                "Cache-Control",
                f"public, s-maxage={cache_seconds}, stale-while-revalidate={cache_seconds // 2}",
            )
        self.end_headers()
        self.wfile.write(body)


if __name__ == "__main__":
    from http.server import ThreadingHTTPServer

    ROOT_DIR = Path(__file__).resolve().parent.parent

    class LocalDevHandler(handler):
        def do_GET(self):
            path = urlparse(self.path).path
            if path.startswith("/api/weather"):
                return super().do_GET()
            index_file = ROOT_DIR / "index.html"
            if path in ("/", "/index.html") and index_file.exists():
                content = index_file.read_bytes()
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(content)
                return
            self.send_error(404, "Not found")

    server = ThreadingHTTPServer(("127.0.0.1", 8000), LocalDevHandler)
    print("Local test site running at http://127.0.0.1:8000  (Ctrl+C to stop)")
    server.serve_forever()
