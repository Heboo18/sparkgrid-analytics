# functions the web app uses to talk to Google Cloud:
# Cloud Storage (datasets and results) + Dataproc (running the spark job)

import io
import json
import os
from datetime import datetime

import pandas as pd
from google.cloud import storage
from google.cloud import dataproc_v1

PROJECT_ID = os.getenv("PROJECT_ID")
REGION = os.getenv("REGION", "us-central1")
BUCKET = os.getenv("BUCKET")
CLUSTER = os.getenv("CLUSTER", "spark-cluster")

bucket = storage.Client().bucket(BUCKET)
dataproc = dataproc_v1.JobControllerClient(
    client_options={"api_endpoint": f"{REGION}-dataproc.googleapis.com:443"})


# ---------- cloud storage ----------

def upload_bytes(name, data):
    bucket.blob(name).upload_from_string(data)


def read_bytes(name, max_bytes=None):
    if max_bytes:
        return bucket.blob(name).download_as_bytes(start=0, end=max_bytes)
    return bucket.blob(name).download_as_bytes()


def read_json(name):
    try:
        return json.loads(read_bytes(name))
    except Exception:
        return None


def list_files(prefix):
    return list(bucket.list_blobs(prefix=prefix))


def list_datasets():
    # a dataset is a file in datasets/ or a folder in datasets/ (like the big taxi data)
    sizes = {}
    for blob in list_files("datasets/"):
        name = blob.name.split("/")[1]
        if name == "":
            continue
        sizes[name] = sizes.get(name, 0) + blob.size
    result = []
    for name in sizes:
        result.append({"name": name, "size_mb": round(sizes[name] / 1024 / 1024, 2)})
    return result


def guess_format(name):
    if name.lower().endswith(".csv"):
        return "csv"
    if name.lower().endswith(".json"):
        return "json"
    return "parquet"


def dataset_preview(name, fmt):
    path = "datasets/" + name
    if fmt == "csv":
        # only read the first 2 MB, enough for a preview
        # sep=None lets pandas find the separator (, or ;)
        return pd.read_csv(io.BytesIO(read_bytes(path, 2000000)), nrows=500, sep=None, engine="python")
    if fmt == "json":
        return pd.read_json(io.BytesIO(read_bytes(path, 2000000)), lines=True, nrows=500)
    # parquet: a single file or the first file of a folder
    if not name.endswith(".parquet"):
        files = [b.name for b in list_files(path + "/") if b.name.endswith(".parquet")]
        path = files[0]
    return pd.read_parquet(io.BytesIO(read_bytes(path))).head(500)


# ---------- dataproc jobs ----------

def submit_job(dataset, fmt, config, name, spark_properties=None):
    job_id = "job-" + datetime.now().strftime("%Y%m%d-%H%M%S")
    out = f"gs://{BUCKET}/jobs/{job_id}"

    # upload the latest spark_job.py so the cluster runs it
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "spark_job.py"), "rb") as f:
        upload_bytes("code/spark_job.py", f.read())

    job = {
        "placement": {"cluster_name": CLUSTER},
        "reference": {"job_id": job_id},
        "pyspark_job": {
            "main_python_file_uri": f"gs://{BUCKET}/code/spark_job.py",
            "args": [f"gs://{BUCKET}/datasets/{dataset}", fmt, out, json.dumps(config)],
            "properties": spark_properties or {},
        },
    }
    dataproc.submit_job(project_id=PROJECT_ID, region=REGION, job=job)

    meta = {"job_id": job_id, "name": name, "dataset": dataset, "tasks": config["tasks"],
            "submitted": datetime.now().strftime("%Y-%m-%d %H:%M:%S")}
    upload_bytes(f"jobs/{job_id}/job.json", json.dumps(meta))
    return meta


def job_status(job_id):
    job = dataproc.get_job(project_id=PROJECT_ID, region=REGION, job_id=job_id)
    state = job.status.state.name

    if state in ["PENDING", "SETUP_DONE"]:
        status = "queued"
    elif state == "RUNNING":
        status = "running"
    elif state == "DONE":
        status = "completed"
    else:
        status = "failed"   # ERROR or CANCELLED

    # start time = when it changed to RUNNING, end time = when it finished
    start = ""
    end = ""
    for old in job.status_history:
        if old.state.name == "RUNNING":
            start = old.state_start_time.strftime("%Y-%m-%d %H:%M:%S")
    if state == "RUNNING":
        start = job.status.state_start_time.strftime("%Y-%m-%d %H:%M:%S")
    if status in ["completed", "failed"]:
        end = job.status.state_start_time.strftime("%Y-%m-%d %H:%M:%S")

    error = ""
    if status == "failed":
        own = read_json(f"jobs/{job_id}/status.json")   # written by spark_job.py
        if own and "error" in own:
            error = own["error"]
        else:
            error = job.status.details

    # how long the job took (or is taking now)
    duration = ""
    if start != "":
        t1 = datetime.strptime(start, "%Y-%m-%d %H:%M:%S")
        t2 = datetime.strptime(end, "%Y-%m-%d %H:%M:%S") if end != "" else datetime.utcnow()
        seconds = int((t2 - t1).total_seconds())
        duration = f"{seconds // 60} min {seconds % 60} sec"

    link = f"https://console.cloud.google.com/dataproc/jobs/{job_id}?region={REGION}&project={PROJECT_ID}"
    return {"status": status, "start": start, "end": end, "duration": duration, "error": error, "link": link}


def list_jobs():
    jobs = []
    for blob in list_files("jobs/"):
        if blob.name.endswith("/job.json"):
            jobs.append(json.loads(blob.download_as_bytes()))
    jobs.reverse()   # job ids are dates, so newest first
    return jobs


def output_files(job_id):
    # spark saves every csv as a folder with a part-xxxx.csv file inside
    files = [("results.json", f"jobs/{job_id}/results.json")]
    for blob in list_files(f"jobs/{job_id}/"):
        if blob.name.endswith(".csv"):
            folder = blob.name.split("/")[2]
            files.append((folder + ".csv", blob.name))
    return files
