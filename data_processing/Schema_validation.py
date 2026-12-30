from pyspark.sql import functions as F

def validate_stock_data(df):

    errors = []

    # 1. Required columns validation
    required_columns = [
        "date", "Open", "High", "Low", "Close",
        "latest_traded_price",
        "volume_weighted_average_price",
        "Volume", "Turnover",
        "daily_percentage_change",
        "daily_return", "price_range"
    ]

    missing_columns = [
        col for col in required_columns
        if col not in df.columns
    ]

    if missing_columns:
        errors.append(f"Missing columns: {missing_columns}")

    # Stop if required columns are missing
    if errors:
        return False, errors

    # 2. Data type validation
    expected_types = {
        "date": "date",
        "Open": "double",
        "High": "double",
        "Low": "double",
        "Close": "double",
        "Volume": "bigint",
        "daily_return": "double",
        "price_range": "double"
    }

    actual_types = dict(df.dtypes)

    for col, expected_type in expected_types.items():
        if actual_types.get(col) != expected_type:
            errors.append(
                f"{col}: expected {expected_type}, "
                f"got {actual_types.get(col)}"
            )

    # 3. NULL validation
    critical_columns = [
        "date", "Open", "High", "Low", "Close", "Volume"
    ]

    null_conditions = [
        F.count(
            F.when(F.col(c).isNull(), 1)
        ).alias(c)
        for c in critical_columns
    ]

    null_counts = df.select(*null_conditions).first().asDict()

    for col, count in null_counts.items():
        if count > 0:
            errors.append(f"{col} contains {count} NULL values")

    # 4. Duplicate validation
    duplicates = (
        df.groupBy("date", "symbol")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicates > 0:
        errors.append("Duplicate stock records found")

    # 5. Business rule validation
    invalid_records = df.filter(
        (F.col("High") < F.col("Low")) |
        (F.col("High") < F.col("Open")) |
        (F.col("High") < F.col("Close")) |
        (F.col("Low") > F.col("Open")) |
        (F.col("Low") > F.col("Close")) |
        (F.col("Volume") < 0)
    ).limit(1).count()

    if invalid_records > 0:
        errors.append("Invalid stock price or volume records found")

    # 6. Feature validation
    invalid_features = df.filter(
        ~F.col("price_range").eqNullSafe(
            F.col("High") - F.col("Low")
        )
    ).limit(1).count()

    if invalid_features > 0:
        errors.append("Incorrect price_range calculation")

    # Final result
    if errors:
        return False, errors

    return True, ["All validation checks passed"]