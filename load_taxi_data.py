# run once on the Dataproc cluster to prepare the big dataset.
# the monthly NYC taxi files are first copied to gs://<bucket>/raw/ (see README),
# they have small type differences so we cast them to the same types and join them.
#
#   gcloud dataproc jobs submit pyspark load_taxi_data.py --cluster=spark-cluster --region=us-central1 -- <bucket>

import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

bucket = sys.argv[1]
spark = SparkSession.builder.appName("load-taxi-data").getOrCreate()

types = {"VendorID": "int", "tpep_pickup_datetime": "timestamp", "tpep_dropoff_datetime": "timestamp",
         "passenger_count": "double", "trip_distance": "double", "RatecodeID": "double",
         "PULocationID": "int", "DOLocationID": "int", "payment_type": "int", "fare_amount": "double",
         "tip_amount": "double", "tolls_amount": "double", "total_amount": "double"}

full = None
for month in ["2023-01", "2023-02", "2023-03"]:
    df = spark.read.parquet(f"gs://{bucket}/raw/yellow_tripdata_{month}.parquet")
    df = df.select([F.col(c).cast(t) for c, t in types.items()])
    if full is None:
        full = df
    else:
        full = full.union(df)

full.write.mode("overwrite").parquet(f"gs://{bucket}/datasets/nyc_taxi_2023")
print("rows:", spark.read.parquet(f"gs://{bucket}/datasets/nyc_taxi_2023").count())

# small csv (100k rows) to test the upload page of the app
small = spark.read.parquet(f"gs://{bucket}/datasets/nyc_taxi_2023").limit(100000)
small.coalesce(1).write.mode("overwrite").option("header", True).csv(f"gs://{bucket}/raw/taxi_sample")
