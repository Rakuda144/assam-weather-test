"""Log Jorhat forecasts and station readings to a CSV. Not used by the website."""
import csv
import json
import sys
import urllib.parse
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

IST = timezone(timedelta(hours=5, minutes=30))
SACHET = "https://sachet.ndma.gov.in/cap_public_website/GetGeocodingWeather"
SITE = "https://assamweathercast-one.vercel.app/api/weather"
FIELDS = ["fetched_at_ist", "source", "for_date", "low_c", "high_c", "note"]


def get_json(url, method="GET"):
    req = urllib.request.Request(url, method=method, headers={"User-Agent": "assam-weather-test collector"})
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.load(resp)


def sachet_rows(data):
    # Only the daily IMD forecast. SACHET's hourly list repeats older values under new times.
    for day in data["weather"]["IMDForecast"]:
        date = datetime.strptime(day["date"].replace("IST ", ""), "%a %b %d %H:%M:%S %Y")
        yield "sachet_imd_daily", date.strftime("%Y-%m-%d"), day["temp_min"], day["temp_max"], day["condition"]


def site_rows(data, today):
    for mode in ("1hr", "3hr"):
        feed = data["forecasts"].get(mode)
        if not feed or not feed.get("is_imd"):
            continue
        by_date = {}
        for step in feed["steps"]:
            if step["date"] >= today and step["temp_c"] is not None:
                by_date.setdefault(step["date"], []).append(step["temp_c"])
        for date, temps in by_date.items():
            # "points" shows how much of the day the feed covers
            yield f"imd_{mode}", date, min(temps), max(temps), f"run {feed['model_run_ist']}; points {len(temps)}"

    obs = data.get("live_station_observation")
    if obs:
        yield ("station_past_24h", obs["observed_iso"][:10], obs.get("last_24h_min_c"), obs.get("last_24h_max_c"),
               f"{obs['station_name']}; ending {obs['observed_ist']}")


def main(out):
    now = datetime.now(IST)
    today = now.strftime("%Y-%m-%d")
    query = urllib.parse.urlencode({"address": "Jorhat, Assam"})
    sources = {
        "SACHET": lambda: list(sachet_rows(get_json(f"{SACHET}?{query}", "POST"))),
        "site": lambda: list(site_rows(get_json(f"{SITE}?lat=26.7509&lon=94.2037&nocache=1"), today)),
    }
    rows, failed = [], []
    for name, fetch in sources.items():
        try:
            rows += fetch()
        except Exception as exc:  # one source failing must not lose the other
            failed.append(f"{name}: {exc}")

    path = Path(out)
    new = not path.exists()
    with path.open("a", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh)
        if new:
            writer.writerow(FIELDS)
        writer.writerows([now.strftime("%Y-%m-%d %H:%M"), *row] for row in rows)

    print(f"Saved {len(rows)} rows")
    for line in failed:
        print(f"::warning::{line}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "jorhat_log.csv"))
