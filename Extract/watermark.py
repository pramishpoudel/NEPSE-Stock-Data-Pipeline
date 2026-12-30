import json
import os

WATERMARK_FILE = "checkpoints/watermarks.json"


def load_watermarks():
    if not os.path.exists(WATERMARK_FILE):
        return {}

    with open(WATERMARK_FILE, "r") as file:
        return json.load(file)


def save_watermark(symbol, latest_date):
    watermarks = load_watermarks()

    watermarks[symbol] = str(latest_date)

    os.makedirs("checkpoints", exist_ok=True)

    with open(WATERMARK_FILE, "w") as file:
        json.dump(watermarks, file, indent=4)