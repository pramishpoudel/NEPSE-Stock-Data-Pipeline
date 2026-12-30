from pyspark.sql import SparkSession
import pyspark
from pyspark.sql.functions import col,to_date,sum
import os,sys
from pyspark.sql import functions as F
from Schema_validation import validate_stock_data

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
spark = (
    SparkSession.builder
        .master("local[*]")
        .appName("Stock Analysis")
        .config("spark.hadoop.fs.s3a.endpoint", "http://localhost:9010")
        .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.jars.packages","org.apache.hadoop:hadoop-aws:3.5.0")
        .getOrCreate()
)

df = spark.read.option("multiLine", "true").json("s3a://bronze/nepse/NABIL/data.json")
cols = df.select('cols').first()[0]
rows = df.select('rows').first()[0]

stock_df = spark.createDataFrame(rows,schema=cols)

stock_df_data = stock_df.withColumn("d", to_date(col("d"), "yyyy-MM-dd")) \
                        .withColumn("o", col("o").cast("double")) \
                        .withColumn("h", col("h").cast("double")) \
                        .withColumn("l", col("l").cast("double")) \
                        .withColumn("c", col("c").cast("double")) \
                        .withColumn("ltp", col("ltp").cast("double")) \
                        .withColumn("vwap", col("vwap").cast("double")) \
                        .withColumn("vol", col("vol").cast("long")) \
                        .withColumn("to", col("to").cast("double")) \
                        .withColumn("dp", col("dp").cast("double"))

stock_df_rename = stock_df_data.withColumnRenamed("o", "Open")\
                                .withColumnRenamed("h", "High")\
                                .withColumnRenamed("l", "Low")\
                                .withColumnRenamed("c", "Close")\
                                .withColumnRenamed("ltp", "Latest_Traded_Price")\
                                .withColumnRenamed("Vwap", "Volume-weighted_average_price")\
                                .withColumnRenamed("vol", "Volume")\
                                .withColumnRenamed("to", "Turnover")\
                                .withColumnRenamed("dp", "Daily_percentage_Change")\
                                .withColumnRenamed("d", "Day")\


stock_df_updated = (
    stock_df_rename
    .withColumn(
        "daily_return",
        F.col("Close") * F.col("Daily_percentage_Change")
    )
    .withColumn(
        "price_range",
        F.col("High") - F.col("Low")
    )
)

 
 