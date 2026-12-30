import requests
import json

BASE_URL = (
    "https://omitnomis.github.io/"
    "ShareSansarScraper/api/history/"
)

def extract_stock_data(symbol):

    url = f"{BASE_URL}{symbol}.json"

    response = requests.get(url, timeout=30)
    response.raise_for_status()

    return response.json()