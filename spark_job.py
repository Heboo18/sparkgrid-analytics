# Spark job that runs on the Dataproc cluster (Google Cloud)
# steps: read data from Cloud Storage -> profile -> preparation -> analytics tasks -> save results

import sys
import json
import time
from datetime import datetime

import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml.feature import VectorAssembler, StandardScaler, StringIndexer
from pyspark.ml.regression import LinearRegression
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import RegressionEvaluator, ClusteringEvaluator
from pyspark.ml.evaluation import MulticlassClassificationEvaluator, BinaryClassificationEvaluator
from pyspark.ml.fpm import FPGrowth


def save_json(spark, path, data):
    # write a small json file to cloud storage (gs://...) using the hadoop file system
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    f = fs.create(hadoop_path, True)
    f.write(bytearray(json.dumps(data, default=str).encode("utf-8")))
    f.close()


def save_csv(df, path):
    df.coalesce(1).write.mode("overwrite").option("header", True).csv(path)


def get_size_mb(spark, path):
    # size of a file or a folder in cloud storage
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    fs = hadoop_path.getFileSystem(spark._jsc.hadoopConfiguration())
    size = fs.getContentSummary(hadoop_path).getLength()
    return round(size / 1024 / 1024, 2)


def read_data(spark, path, file_format):
    if file_format == "csv":
        # some files (like the UCI bank dataset) use ; instead of ,
        first_line = spark.read.text(path).first()[0]
        sep = ";" if first_line.count(";") > first_line.count(",") else ","
        return spark.read.csv(path, header=True, inferSchema=True, sep=sep)
    elif file_format == "json":
        return spark.read.json(path)
    else:
        return spark.read.parquet(path)


# ---------------- data profile ----------------

def profile(spark, df, path, save_path):
    rows = df.count()
    number_cols = [c for c, t in df.dtypes if t in ["int", "bigint", "double", "float"]]

    # missing values in each column
    missing = df.select([F.count(F.when(F.col(c).isNull(), c)).alias(c) for c in df.columns]).collect()[0]

    # distinct values in each column (approx because exact is slow on big data)
    distinct = df.select([F.approx_count_distinct(c).alias(c) for c in df.columns]).collect()[0]

    # min, max, mean, median (50%) of the numeric columns
    summary = df.select(number_cols).summary("min", "max", "mean", "50%").toPandas()
    summary = summary.set_index("summary")

    table = pd.DataFrame()
    table["column"] = df.columns
    table["type"] = [t for c, t in df.dtypes]
    table["missing"] = [missing[c] for c in df.columns]
    table["missing_%"] = round(table["missing"] / rows * 100, 2)
    table["distinct"] = [distinct[c] for c in df.columns]
    table["min"] = [summary[c]["min"] if c in number_cols else "" for c in df.columns]
    table["max"] = [summary[c]["max"] if c in number_cols else "" for c in df.columns]
    table["mean"] = [summary[c]["mean"] if c in number_cols else "" for c in df.columns]
    table["median"] = [summary[c]["50%"] if c in number_cols else "" for c in df.columns]

    # save the table to cloud storage as csv
    save_csv(spark.createDataFrame(table.astype(str)), save_path)

    return {"rows": rows,
            "columns": len(df.columns),
            "size_mb": get_size_mb(spark, path),
            "column_stats": table.to_dict("records")}


# ---------------- data preparation ----------------

def prepare(df, prep):
    steps = []
    steps.append({"step": "original data", "rows": df.count()})

    if prep["filter"] != "":
        df = df.filter(prep["filter"])
        steps.append({"step": "filter: " + prep["filter"], "rows": df.count()})

    if prep["drop_duplicates"]:
        df = df.dropDuplicates()
        steps.append({"step": "remove duplicates", "rows": df.count()})

    if prep["missing"] == "drop":
        df = df.dropna()
        steps.append({"step": "drop rows with missing values", "rows": df.count()})
    elif prep["missing"] == "fill":
        df = df.fillna(0)
        df = df.fillna("unknown")
        steps.append({"step": "fill missing values with 0 / unknown", "rows": df.count()})

    return df, steps


# ---------------- task 1: linear regression (supervised) ----------------

def regression(df, p, out):
    target = p["target"]
    features = p["features"]

    data = df.select(features + [target]).dropna()
    assembler = VectorAssembler(inputCols=features, outputCol="features")
    data = assembler.transform(data)
    train, test = data.randomSplit([0.8, 0.2], seed=42)

    lr = LinearRegression(featuresCol="features", labelCol=target)
    model = lr.fit(train)
    predictions = model.transform(test)

    evaluator = RegressionEvaluator(labelCol=target, predictionCol="prediction")
    rmse = evaluator.evaluate(predictions, {evaluator.metricName: "rmse"})
    r2 = evaluator.evaluate(predictions, {evaluator.metricName: "r2"})

    save_csv(predictions.select(features + [target, "prediction"]).limit(1000), out + "/regression")

    coefficients = {}
    for i in range(len(features)):
        coefficients[features[i]] = model.coefficients[i]

    return {"target": target, "rmse": rmse, "r2": r2, "coefficients": coefficients}


# ---------------- task: classification (supervised) ----------------

def classification(df, p, out):
    label = p["label"]
    features = p["features"]

    data = df.select(features + [label]).dropna()
    # the label can be text (like "yes"/"no") so change it to numbers 0, 1, 2...
    indexer = StringIndexer(inputCol=label, outputCol="label_index").fit(data)
    data = indexer.transform(data)
    data = VectorAssembler(inputCols=features, outputCol="features").transform(data)
    train, test = data.randomSplit([0.8, 0.2], seed=42)

    lr = LogisticRegression(featuresCol="features", labelCol="label_index", maxIter=20)
    model = lr.fit(train)
    predictions = model.transform(test)

    evaluator = MulticlassClassificationEvaluator(labelCol="label_index", predictionCol="prediction")
    accuracy = evaluator.evaluate(predictions, {evaluator.metricName: "accuracy"})
    f1 = evaluator.evaluate(predictions, {evaluator.metricName: "f1"})
    auc = None
    if len(indexer.labels) == 2:
        auc = BinaryClassificationEvaluator(labelCol="label_index").evaluate(predictions)

    # confusion matrix: real class vs predicted class
    labels = indexer.labels
    matrix = predictions.groupBy("label_index", "prediction").count().collect()
    confusion = []
    for row in matrix:
        confusion.append({"real": labels[int(row["label_index"])],
                          "predicted": labels[int(row["prediction"])],
                          "count": row["count"]})

    save_csv(predictions.select(features + [label, "prediction"]).limit(1000), out + "/classification")
    return {"label": label, "classes": labels, "accuracy": accuracy, "f1": f1, "auc": auc,
            "train_rows": train.count(), "test_rows": test.count(), "confusion": confusion}


# ---------------- task 2: k-means (unsupervised) ----------------

def kmeans(df, p, out):
    features = p["features"]
    k = p["k"]

    data = df.select(features).dropna()
    data = VectorAssembler(inputCols=features, outputCol="raw_features").transform(data)
    # scaling so big columns don't control the distance
    data = StandardScaler(inputCol="raw_features", outputCol="features").fit(data).transform(data)

    model = KMeans(k=k, seed=42).fit(data)
    predictions = model.transform(data)
    silhouette = ClusteringEvaluator().evaluate(predictions)

    # size and average of each cluster
    averages = [F.round(F.avg(c), 2).alias("avg_" + c) for c in features]
    clusters = predictions.groupBy("prediction").agg(F.count("*").alias("size"), *averages)
    clusters = clusters.orderBy("prediction")

    save_csv(clusters, out + "/kmeans")
    return {"k": k, "silhouette": silhouette, "clusters": [row.asDict() for row in clusters.collect()]}


# ---------------- task 3: fp-growth association rules ----------------

def fpgrowth(df, p, out):
    columns = p["columns"]

    # every row becomes a list of items like ["payment_type=1", "PULocationID=161"]
    items = [F.concat(F.lit(c + "="), F.col(c).cast("string")) for c in columns]
    data = df.select(columns).dropna().withColumn("items", F.array(items))

    fp = FPGrowth(itemsCol="items", minSupport=p["min_support"], minConfidence=p["min_confidence"])
    model = fp.fit(data)
    rules = model.associationRules.orderBy(F.desc("lift")).limit(20)

    # csv can't save lists so turn them into text
    rules = rules.withColumn("antecedent", F.concat_ws(", ", "antecedent"))
    rules = rules.withColumn("consequent", F.concat_ws(", ", "consequent"))

    save_csv(rules, out + "/fpgrowth")
    return {"rules": [row.asDict() for row in rules.collect()]}


# ---------------- task 4: time-based aggregation ----------------

def time_agg(df, p, out):
    time_col = p["time_column"]
    value_col = p["value_column"]

    data = df.withColumn("period", F.date_trunc(p["granularity"], F.col(time_col).cast("timestamp")))
    result = data.groupBy("period").agg(F.count("*").alias("records"),
                                        F.round(F.avg(value_col), 2).alias("avg_value"))
    result = result.dropna().orderBy("period")
    result = result.withColumn("period", F.col("period").cast("string"))

    save_csv(result, out + "/time_agg")
    return {"granularity": p["granularity"], "value_column": value_col,
            "series": [row.asDict() for row in result.limit(1000).collect()]}


# ---------------- main ----------------

# arguments: input path, format, output folder, config (json text)
input_path = sys.argv[1]
file_format = sys.argv[2]
out = sys.argv[3]
config = json.loads(sys.argv[4])

spark = SparkSession.builder.appName("spark-analytics-job").getOrCreate()
results = {"started": str(datetime.now()), "params": config["params"], "timings": {}, "tasks": {}}
save_json(spark, out + "/status.json", {"state": "running"})

try:
    start = time.time()
    df = read_data(spark, input_path, file_format)

    if config["profile"]:
        results["profile"] = profile(spark, df, input_path, out + "/profile")

    df, results["prep_steps"] = prepare(df, config["prep"])

    if config["profile"]:
        # save prepared data and make a summary of it
        df.write.mode("overwrite").parquet(out + "/prepared_data")
        df = spark.read.parquet(out + "/prepared_data")
        results["prepared_profile"] = profile(spark, df, out + "/prepared_data", out + "/prepared_profile")

    # keep the prepared data in memory because all tasks use it
    df = df.cache()

    for task in config["tasks"]:
        t = time.time()
        params = config["params"][task]
        if task == "classification":
            results["tasks"][task] = classification(df, params, out)
        elif task == "regression":
            results["tasks"][task] = regression(df, params, out)
        elif task == "kmeans":
            results["tasks"][task] = kmeans(df, params, out)
        elif task == "fpgrowth":
            results["tasks"][task] = fpgrowth(df, params, out)
        elif task == "time_agg":
            results["tasks"][task] = time_agg(df, params, out)
        results["timings"][task] = round(time.time() - t, 2)

    results["timings"]["total"] = round(time.time() - start, 2)
    results["finished"] = str(datetime.now())
    save_json(spark, out + "/results.json", results)
    save_json(spark, out + "/status.json", {"state": "completed"})

except Exception as e:
    save_json(spark, out + "/status.json", {"state": "failed", "error": str(e)[:1000]})
    raise
