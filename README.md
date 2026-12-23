# Spark Analytics Service

Cloud data analytics service with PySpark on Google Cloud.

خدمة سحابية لتحليل البيانات باستخدام PySpark على Google Cloud. المستخدم بيرفع ملف بيانات، بيختار عمليات التجهيز والتحليل، بيبعت Spark job، بيتابع حالته، وبيشوف النتائج وبينزّلها.

**App link / رابط الموقع:** https://spark-analytics-564946753683.us-central1.run.app

The user uploads a dataset, chooses data preparation and analytics tasks, submits a Spark job,
follows its status and sees / downloads the results.

## Files / الملفات

- `app.py` - web interface (Streamlit), runs on Cloud Run / واجهة الموقع
- `backend.py` - Cloud Storage (files) and Dataproc (submit job, job status) / الاتصال بالتخزين وتشغيل الـ jobs
- `spark_job.py` - the PySpark job: data profile, data preparation, classification (logistic regression), linear regression, K-Means, FP-Growth, time aggregation / تحليلات Spark
- `load_taxi_data.py` - prepares the big NYC taxi dataset (run once) / تجهيز بيانات التكسي (مرة وحدة)
- `benchmark.py` - performance test with 1, 2, 4, 8 workers (speedup + efficiency) / اختبار الأداء
- `Dockerfile`, `requirements.txt` - to deploy the app / لرفع الموقع

## Architecture / بنية النظام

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

الملفات المرفوعة بتنحفظ بمجلد `datasets/`. الموقع بيبعت `spark_job.py` للـ cluster، والـ job بيقرأ البيانات من الـ bucket وبيحفظ النتائج بمجلد `jobs/<job_id>/`. الموقع بيقرأ حالة الـ job من Dataproc والنتائج من الـ bucket.

## Setup (in Cloud Shell) / طريقة التشغيل

Open Cloud Shell (the `>_` button at the top of the Google Cloud console) and run:

افتح Cloud Shell (زر `>_` فوق بصفحة Google Cloud) وشغّل الأوامر بالترتيب:

```bash
git clone https://github.com/Heboo18/sparkgrid-analytics.git
cd sparkgrid-analytics
export PROJECT_ID=$(gcloud config get-value project)
export REGION=us-central1
export BUCKET=$PROJECT_ID-spark-data
```

**1. Enable the services / تفعيل الخدمات**

```bash
gcloud services enable dataproc.googleapis.com run.googleapis.com cloudbuild.googleapis.com artifactregistry.googleapis.com compute.googleapis.com storage.googleapis.com
```

**2. Create the bucket / إنشاء مكان التخزين**

```bash
gcloud storage buckets create gs://$BUCKET --location=$REGION
```

**3. Give the default service account the roles it needs / إعطاء الصلاحيات**

```bash
export PROJECT_NUMBER=$(gcloud projects describe $PROJECT_ID --format="value(projectNumber)")
export SA=$PROJECT_NUMBER-compute@developer.gserviceaccount.com
for ROLE in roles/dataproc.worker roles/dataproc.editor roles/storage.objectAdmin roles/cloudbuild.builds.builder; do
  gcloud projects add-iam-policy-binding $PROJECT_ID --member=serviceAccount:$SA --role=$ROLE --condition=None --quiet
done
```

**4. Create the Dataproc cluster** (one machine with 8 vCPUs, deleted automatically after 2 hours without jobs)

إنشاء الـ cluster: جهاز واحد فيه 8 معالجات، بينحذف لحاله بعد ساعتين بدون شغل.

```bash
gcloud compute networks subnets update default --region=$REGION --enable-private-ip-google-access
gcloud dataproc clusters create spark-cluster --region=$REGION --single-node --master-machine-type=e2-standard-8 --master-boot-disk-size=100 --image-version=2.2-debian12 --enable-component-gateway --max-idle=2h
```

**5. Load the dataset** (NYC Yellow Taxi, Jan-Mar 2023, from https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

تنزيل بيانات التكسي (9.4 مليون رحلة) وتجهيزها بـ Spark.

```bash
for M in 2023-01 2023-02 2023-03; do
  curl -O https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_$M.parquet
  gcloud storage cp yellow_tripdata_$M.parquet gs://$BUCKET/raw/
done
gcloud dataproc jobs submit pyspark load_taxi_data.py --cluster=spark-cluster --region=$REGION -- $BUCKET
```

**5b. Second dataset (UCI Bank Marketing)** - download https://archive.ics.uci.edu/dataset/222/bank+marketing , unzip it, then unzip `bank.zip` and upload `bank-full.csv` from the Datasets page of the app (the file uses `;`, the app finds it automatically).

الداتاسيت الثانية: نزّل ملف bank-full.csv من UCI وارفعه من صفحة Datasets بالموقع.

**6. Deploy the web app / رفع الموقع**

```bash
gcloud run deploy spark-analytics --source . --region=$REGION --allow-unauthenticated --memory=2Gi --set-env-vars=PROJECT_ID=$PROJECT_ID,REGION=$REGION,BUCKET=$BUCKET,CLUSTER=spark-cluster
```

At the end it prints the app URL. / بالآخر بيطلع رابط الموقع.

## Using the app / طريقة الاستخدام

1. **Datasets**: upload a CSV / JSON / Parquet file, see its format, columns, types and first rows.
2. **New job**: choose the dataset, the preparation steps (filter, remove duplicates, missing values) and the tasks, then Submit job.
3. **Job history**: status (queued / running / completed / failed), start and end time, error message, link to the job in Dataproc.
4. **Results**: data profile, prepared data summary, results of each task, download buttons.

1. **Datasets**: ارفع ملف CSV أو JSON أو Parquet، وشوف صيغته وأعمدته وأول الصفوف.
2. **New job**: اختار البيانات وخطوات التجهيز والتحليلات، واضغط Submit job.
3. **Job history**: حالة الـ job، ووقت البداية والنهاية، ورسالة الخطأ إذا فشل.
4. **Results**: إحصائيات البيانات، والبيانات بعد التجهيز، ونتيجة كل تحليل، وأزرار التحميل.

## Performance test / اختبار الأداء

Same dataset and same parameters with 1, 2, 4 and 8 workers, 3 runs each (plus one warm-up run).
One worker = one Spark executor with 1 core and 2 GB memory (`spark.executor.instances` = 1, 2, 4, 8,
dynamic allocation off), because the free trial allows only 8 vCPUs at the same time.

```bash
pip install -r requirements.txt
python benchmark.py
```

نفس البيانات ونفس الإعدادات على 1 و2 و4 و8 workers، كل واحد 3 مرات. كل worker هو Spark executor بمعالج واحد و2 GB، لأنه الحساب المجاني بيسمح بـ 8 معالجات بس.

Outputs `benchmark_runs.csv`, `benchmark_summary.csv` (mean, median, speedup, efficiency) and `benchmark_chart.png`.

## When you finish / لما تخلص

The cluster costs money while it exists. Delete it when you don't need it (create it again with step 4):

احذف الـ cluster لما تخلص عشان ما يصرف من الرصيد (وبترجع تعمله بالخطوة 4):

```bash
gcloud dataproc clusters delete spark-cluster --region=$REGION
```
