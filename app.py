# Streamlit web app (runs on Google Cloud Run)

import pandas as pd
import streamlit as st

import backend as db

st.set_page_config(page_title="Spark Analytics Service", layout="wide")
page = st.sidebar.radio("Menu", ["Datasets", "New job", "Job history", "Results"])


def default(options, name):
    return options.index(name) if name in options else 0


# ---------------- upload + dataset info ----------------
if page == "Datasets":
    st.header("Datasets")
    up = st.file_uploader("Upload a CSV, JSON or Parquet file", type=["csv", "json", "parquet"])
    st.caption("Max about 30 MB from the browser. The big dataset is loaded with load_taxi_data.py")
    if up and st.button("Upload"):
        db.upload_bytes("datasets/" + up.name, up.getvalue())
        st.success(f"Uploaded to gs://{db.BUCKET}/datasets/{up.name}")

    datasets = db.list_datasets()
    if datasets:
        st.dataframe(pd.DataFrame(datasets), width="stretch")
        names = [d["name"] for d in datasets]
        name = st.selectbox("Dataset info", names)
        fmt = db.guess_format(name)
        try:
            sample = db.dataset_preview(name, fmt)
            st.write(f"Format: **{fmt}** | Columns: **{len(sample.columns)}**")
            st.dataframe(pd.DataFrame({"column": sample.columns, "type": sample.dtypes.astype(str)}))
            st.dataframe(sample.head(10), width="stretch")
        except Exception as e:
            st.error(f"This file is not a valid {fmt} file: {e}")


# ---------------- choose operations and submit ----------------
elif page == "New job":
    st.header("New Spark job")
    datasets = db.list_datasets()
    if not datasets:
        st.warning("Upload a dataset first")
        st.stop()

    names = [d["name"] for d in datasets]
    name = st.selectbox("Dataset", names)
    fmt = db.guess_format(name)
    sample = db.dataset_preview(name, fmt)
    cols = list(sample.columns)
    nums = list(sample.select_dtypes("number").columns)

    st.subheader("Data preparation")
    dedup = st.checkbox("Remove duplicates", value=True)
    missing = st.selectbox("Missing values", ["none", "drop", "fill"])
    filt = st.text_input("Filter (SQL condition)", "fare_amount > 0 AND payment_type IN (1, 2)" if "fare_amount" in cols else "")

    st.subheader("Analytics tasks")
    tasks, params = [], {}

    if st.checkbox("Classification - logistic regression (supervised)", value=True):
        tasks.append("classification")
        # good default for each of our datasets
        label = "payment_type" if "payment_type" in cols else ("y" if "y" in cols else cols[-1])
        params["classification"] = {
            "label": st.selectbox("Label (class column)", cols, index=default(cols, label)),
            "features": st.multiselect("Classification features", nums,
                                       [c for c in ["trip_distance", "fare_amount", "passenger_count", "PULocationID",
                                                    "age", "balance", "duration", "campaign"] if c in nums])}

    if st.checkbox("Linear regression (supervised)", value="fare_amount" in nums):
        tasks.append("regression")
        params["regression"] = {
            "target": st.selectbox("Target", nums, index=default(nums, "fare_amount")),
            "features": st.multiselect("Features", nums, [c for c in ["trip_distance", "passenger_count", "tolls_amount"] if c in nums])}

    if st.checkbox("K-Means clustering (unsupervised)", value=True):
        tasks.append("kmeans")
        params["kmeans"] = {
            "features": st.multiselect("Clustering features", nums, [c for c in ["trip_distance", "fare_amount", "tip_amount",
                                                                               "age", "balance", "duration"] if c in nums]),
            "k": st.slider("k", 2, 10, 4)}

    if st.checkbox("FP-Growth association rules", value=True):
        tasks.append("fpgrowth")
        params["fpgrowth"] = {
            "columns": st.multiselect("Item columns", cols, [c for c in ["payment_type", "RatecodeID", "PULocationID", "DOLocationID",
                                                                           "job", "marital", "education", "housing", "loan", "y"] if c in cols]),
            "min_support": st.number_input("Min support", 0.001, 1.0, 0.02, format="%.3f"),
            "min_confidence": st.number_input("Min confidence", 0.01, 1.0, 0.2)}

    times = [c for c in cols if "date" in c.lower() or "time" in c.lower()]
    if not times:
        st.caption("Time-based aggregation is not possible: this dataset has no date/time column.")
    elif st.checkbox("Time-based aggregation", value=True):
        tasks.append("time_agg")
        params["time_agg"] = {
            "time_column": st.selectbox("Time column", times, index=default(times, "tpep_pickup_datetime")),
            "value_column": st.selectbox("Value column", nums, index=default(nums, "fare_amount")),
            "granularity": st.selectbox("Group by", ["day", "hour", "month"])}

    job_name = st.text_input("Job name", name)
    if st.button("Submit job", type="primary"):
        config = {"profile": True,
                  "prep": {"drop_duplicates": dedup, "missing": missing, "filter": filt},
                  "tasks": tasks, "params": params}
        meta = db.submit_job(name, fmt, config, job_name)
        st.success(f"Job {meta['job_id']} submitted. Go to Job history to follow it.")


# ---------------- status + history ----------------
elif page == "Job history":
    st.header("Job history")
    st.button("Refresh")
    rows = []
    for m in db.list_jobs():
        s = db.job_status(m["job_id"])
        rows.append({"job": m["job_id"], "name": m["name"], "status": s["status"],
                     "submitted": m["submitted"], "start": s["start"], "end": s["end"],
                     "duration": s["duration"],
                     "tasks": ", ".join(m["tasks"]), "error": s["error"], "dataproc job": s["link"]})
    if rows:
        st.dataframe(pd.DataFrame(rows), width="stretch",
                     column_config={"dataproc job": st.column_config.LinkColumn()})
    else:
        st.info("No jobs yet")


# ---------------- results + download ----------------
elif page == "Results":
    st.header("Results")
    jobs = db.list_jobs()
    if not jobs:
        st.info("No jobs yet")
        st.stop()
    job_ids = [m["job_id"] for m in jobs]
    choice = st.selectbox("Job", job_ids)
    meta = jobs[job_ids.index(choice)]
    res = db.read_json(f"jobs/{meta['job_id']}/results.json")
    if not res:
        st.warning("No results (job still running or failed)")
        st.stop()

    p = res["profile"]
    st.subheader("Data profile (original data)")
    st.write(f"Rows: **{p['rows']:,}** | Columns: **{p['columns']}** | Size: **{p['size_mb']} MB**")
    st.dataframe(pd.DataFrame(p["column_stats"]), width="stretch")

    st.subheader("Data preparation")
    st.table(pd.DataFrame(res["prep_steps"]))
    p = res["prepared_profile"]
    st.write(f"Prepared data summary - Rows: **{p['rows']:,}** | Columns: **{p['columns']}** | Size: **{p['size_mb']} MB**")
    st.dataframe(pd.DataFrame(p["column_stats"]), width="stretch")

    t = res["tasks"]
    if "classification" in t:
        r = t["classification"]
        st.subheader("Classification (logistic regression): predict " + r["label"])
        st.caption(f"Settings: {res['params']['classification']}")
        line = f"Accuracy = **{r['accuracy']:.3f}** | F1 = **{r['f1']:.3f}**"
        if r["auc"] is not None:
            line += f" | AUC = **{r['auc']:.3f}**"
        st.write(line + f" | train rows: {r['train_rows']:,} | test rows: {r['test_rows']:,}")
        st.write("Confusion matrix (rows = real class, columns = predicted class)")
        cm = pd.DataFrame(r["confusion"]).pivot_table(index="real", columns="predicted", values="count", fill_value=0)
        st.dataframe(cm)

    if "regression" in t:
        r = t["regression"]
        st.subheader("Linear regression: predict " + r["target"])
        st.caption(f"Settings: {res['params']['regression']}")
        st.write(f"RMSE = **{r['rmse']:.3f}** | R2 = **{r['r2']:.3f}**")
        st.bar_chart(pd.Series(r["coefficients"], name="coefficient"))

    if "kmeans" in t:
        r = t["kmeans"]
        st.subheader(f"K-Means (k={r['k']})")
        st.caption(f"Settings: {res['params']['kmeans']}")
        st.write(f"Silhouette score = **{r['silhouette']:.3f}**")
        st.dataframe(pd.DataFrame(r["clusters"]), width="stretch")

    if "fpgrowth" in t:
        st.subheader("FP-Growth association rules")
        st.caption(f"Settings: {res['params']['fpgrowth']}")
        # the spark job already saved the items as text like "PULocationID=132, RatecodeID=2.0"
        st.dataframe(pd.DataFrame(t["fpgrowth"]["rules"]), width="stretch")

    if "time_agg" in t:
        r = t["time_agg"]
        st.subheader(f"Records per {r['granularity']}")
        st.caption(f"Settings: {res['params']['time_agg']}")
        series = pd.DataFrame(r["series"]).set_index("period")
        st.line_chart(series["records"])
        st.line_chart(series["avg_value"].rename("average " + r["value_column"]))

    st.subheader("Execution time (seconds)")
    st.write(res["timings"])

    st.subheader("Download")
    for name, path in db.output_files(meta["job_id"]):
        st.download_button(name, db.read_bytes(path), file_name=name, key=path)
