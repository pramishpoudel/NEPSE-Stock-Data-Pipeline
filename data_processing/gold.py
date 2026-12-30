from pyspark.sql import SparkSession
from silver import spark
 
 

df = spark.read.parquet(
    "s3a://silver/stock_data"
)

df.printSchema()

df.show(10, truncate=False)

spark.stop()