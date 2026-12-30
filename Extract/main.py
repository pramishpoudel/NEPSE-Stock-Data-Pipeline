from full_load import extract_stock_data
from incremental_load import *
from watermark import *
from minio_storage import BUCKET_NAME, client, save_to_bronze

def main():

    if not client.bucket_exists(BUCKET_NAME):
        client.make_bucket(BUCKET_NAME)

    # symbols = ["NABIL", "NICA", "NLIC", "HDL"]
    symbols = ["NABIL"]
    watermarks = load_watermarks()
    for symbol in symbols:
        try:
            data = extract_stock_data(symbol)

            watermark = watermarks.get(symbol)

            if watermark is None:
                records = data
            else:
                records = incremental_load(symbol, data, watermark)

            if not records:
                print(f"No new records for {symbol}")
                continue

            save_to_bronze(symbol, records)

            latest_date = max(
                record["date"] for record in records
            )

            save_watermark(symbol, latest_date)

            print(f"{symbol} pipeline completed")

        except Exception as e:
            print(f"Error processing {symbol}: {e}")



