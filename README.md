# Spark Analytics Service

Cloud data analytics service with PySpark on Google Cloud.
The user uploads a dataset, chooses data preparation and analytics tasks, submits a Spark job,
follows its status and sees / downloads the results.

## Files

- `app.py` - web interface (Streamlit), runs on Cloud Run
- `backend.py` - Cloud Storage (files) and Dataproc (submit job, job status)
- `spark_job.py` - the PySpark job: data profile, data preparation, linear regression, K-Means, FP-Growth, time aggregation
- `load_taxi_data.py` - prepares the big NYC taxi dataset (run once)
- `benchmark.py` - performance test with 1, 2, 4, 8 workers (speedup + efficiency)
- `Dockerfile`, `requirements.txt` - to deploy the app

## Architecture

```
User (browser) -> Cloud Run (app.py) --submit job--> Dataproc cluster (spark_job.py)
                        |                                   |
                        +------> Cloud Storage bucket <-----+
                                 datasets/  jobs/<job_id>/  code/
```

- Uploaded files are saved in `datasets/` in the bucket.
- The app submits `spark_job.py` to the Dataproc cluster. The job reads the data from the bucket.
- Every job saves its outputs in `jobs/<job_id>/` (results.json, status.json, csv files, prepared data).
- The app reads the job status from Dataproc and the results from the bucket.

## Setup (in Cloud Shell)

Open Cloud Shell (the `>_` button at the top of the Google Cloud console) and run:

```bash
git clone https://github.com/<your-user>/spark-analytics-service.git
cd spark-analytics-service
export PROJECT_ID=$(gcloud config get-value project)
export REGION=us-central1
export BUCKET=$PROJECT_ID-spark-data
```

**1. Enable the services**

```bash
gcloud services enable dataproc.googleapis.com run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com compute.googleapis.com storage.googleapis.com
```

**2. Create the bucket**

```bash
gcloud storage buckets create gs://$BUCKET --location=$REGION
```

**3. Give the default service account the roles it needs**

```bash
export SA=$(gcloud iam service-accounts list --filter="displayName:Compute Engine default" --format="value(email)")
for ROLE in roles/dataproc.worker roles/dataproc.editor roles/storage.objectAdmin roles/cloudbuild.builds.builder; do
  gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA --role=$ROLE
done
```

**4. Create the Dataproc cluster** (one machine with 8 vCPUs, deleted automatically after 2 hours without jobs)

```bash
gcloud compute networks subnets update default --region=$REGION --enable-private-ip-google-access
gcloud dataproc clusters create spark-cluster --region=$REGION --single-node --master-machine-type=e2-standard-8 --master-boot-disk-size=100 --image-version=2.2-debian12 --enable-component-gateway --max-idle=2h
```

**5. Load the dataset** (NYC Yellow Taxi, Jan-Mar 2023, from https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

```bash
for M in 2023-01 2023-02 2023-03; do
  curl -O https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_$M.parquet
  gcloud storage cp yellow_tripdata_$M.parquet gs://$BUCKET/raw/
done
gcloud dataproc jobs submit pyspark load_taxi_data.py --cluster=spark-cluster --region=$REGION -- $BUCKET
```

**6. Deploy the web app**

```bash
gcloud run deploy spark-analytics --source . --region=$REGION --allow-unauthenticated --memory=2Gi --set-env-vars=PROJECT_ID=$PROJECT_ID,REGION=$REGION,BUCKET=$BUCKET,CLUSTER=spark-cluster
```

At the end it prints the app URL.

## Using the app

1. **Datasets**: upload a CSV / JSON / Parquet file, see its format, columns, types and first rows.
2. **New job**: choose the dataset, the preparation steps (filter, remove duplicates, missing values) and the tasks, then Submit job.
3. **Job history**: status (queued / running / completed / failed), start and end time, error message, link to the job in Dataproc.
4. **Results**: data profile, prepared data summary, results of each task, download buttons.

## Performance test

Same dataset and same parameters with 1, 2, 4 and 8 workers, 3 runs each (plus one warm-up run).
One worker = one Spark executor with 1 core and 2 GB memory (`spark.executor.instances` = 1, 2, 4, 8,
dynamic allocation off), because the free trial allows only 8 vCPUs at the same time.

```bash
pip install -r requirements.txt
python benchmark.py
```

Outputs `benchmark_runs.csv`, `benchmark_summary.csv` (mean, median, speedup, efficiency) and `benchmark_chart.png`.

## When you finish

The cluster costs money while it exists. Delete it when you don't need it (create it again with step 4):

```bash
gcloud dataproc clusters delete spark-cluster --region=$REGION
```
