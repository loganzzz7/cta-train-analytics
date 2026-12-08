import os

import requests
from dotenv import load_dotenv


load_dotenv()

API_KEY = os.getenv("CTA_API_KEY")

URL = "https://lapi.transitchicago.com/api/1.0/ttpositions.aspx"

ROUTES = [
    "Red",
    "Blue",
    "Brn",
    "G",
    "Org",
    "Pink",
    "P",
    "Y",
]


def get_route_trains(route: str) -> list[dict]:
    """get curr train pos for one route"""
    params = {
        "key": API_KEY,
        "rt": route,
        "outputType": "JSON",
    }

    response = requests.get(URL, params=params, timeout=10)
    response.raise_for_status()

    data = response.json()

    ctatt = data["ctatt"]

    if ctatt["errCd"] != "0":
        raise RuntimeError(
            f"CTA API error {ctatt['errCd']}: {ctatt['errNm']}"
        )

    observed_at = ctatt["tmst"]

    routes = ctatt.get("route", [])

    if not routes:
        return []

    trains = routes[0].get("train", [])

    return [
        normalize_train(train, route, observed_at)
        for train in trains
    ]


def normalize_train(
    train: dict,
    route: str,
    observed_at: str
) -> dict:
    """noramlize schema of CTA train record"""
    return {
        "observed_at": observed_at,
        "route": route,
        "run_number": train["rn"],
        "destination": train["destNm"],
        "direction": train["trDr"],
        "next_station_id": train["nextStaId"],
        "next_station": train["nextStaNm"],
        "prediction_time": train["prdt"],
        "arrival_time": train["arrT"],
        "is_approaching": train["isApp"] == "1",
        "is_delayed": train["isDly"] == "1",
        "latitude": float(train["lat"]),
        "longitude": float(train["lon"]),
        "heading": int(train["heading"]),
    }


def get_all_trains() -> list[dict]:
    """get and normalize curr train pos for all CTA routes"""
    all_trains = []

    for route in ROUTES:
        trains = get_route_trains(route)
        all_trains.extend(trains)

    return all_trains


def main():
    all_trains = get_all_trains()

    print(f"Total trains: {len(all_trains)}")

    print("\nSample:")
    for train in all_trains[:5]:
        print(train)


if __name__ == "__main__":
    main()