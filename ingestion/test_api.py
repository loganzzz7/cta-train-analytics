import json
import os

import requests
from dotenv import load_dotenv


load_dotenv()

API_KEY = os.getenv("CTA_API_KEY")

URL = "https://lapi.transitchicago.com/api/1.0/ttarrivals.aspx"

params = {
    "key": API_KEY,
    "mapid": "40380",
    "outputType": "JSON",
}

response = requests.get(URL, params=params, timeout=10)

response.raise_for_status()

data = response.json()

print(json.dumps(data, indent=2))