# performance test: same dataset + same parameters with 1, 2, 4 and 8 workers,
# 3 runs each, then the speedup / efficiency table and chart.
#
# each "worker" = one spark executor (dynamic allocation is turned off so spark
# uses exactly that number of executors). run it from Cloud Shell:
#   python benchmark.py

import time

import pandas as pd
import matplotlib.pyplot as plt

import backend as db

DATASET = "nyc_taxi_2023"
WORKERS = [1, 2, 4, 8]
RUNS = 3
CORES_PER_WORKER = "1"      # 1 core per executor on the 8 vCPU cluster
MEMORY_PER_WORKER = "2g"

# same tasks and parameters for every run
CONFIG = {
    "profile": False,
    "prep": {"filter": "", "drop_duplicates": False, "missing": "none"},
    "tasks": ["regression", "kmeans"],
    "params": {
        "regression": {"target": "fare_amount", "features": ["trip_distance", "passenger_count", "tolls_amount"]},
        "kmeans": {"k": 5, "features": ["trip_distance", "fare_amount", "tip_amount", "total_amount"]},
    },
}


def run_job(workers, run):
    properties = {
        "spark.dynamicAllocation.enabled": "false",
        "spark.executor.instances": str(workers),
        "spark.executor.cores": CORES_PER_WORKER,
        "spark.executor.memory": MEMORY_PER_WORKER,
    }
    meta = db.submit_job(DATASET, "parquet", CONFIG, f"benchmark {workers} workers run {run}", properties)

    # wait until the job finishes
    while True:
        time.sleep(15)
        status = db.job_status(meta["job_id"])["status"]
        if status in ["completed", "failed"]:
            break
    if status == "failed":
        print("job failed:", meta["job_id"])
        return None

    timings = db.read_json(f"jobs/{meta['job_id']}/results.json")["timings"]
    print(f"workers={workers} run={run}:", timings)
    return timings


def make_report():
    runs = pd.read_csv("benchmark_runs.csv")
    rows = []
    for task in runs["task"].unique():
        task_runs = runs[runs["task"] == task]
        base = task_runs[task_runs["workers"] == 1]["time_s"].mean()   # 1 worker = baseline (average of 3 runs)
        for n in WORKERS:
            times = task_runs[task_runs["workers"] == n]["time_s"]
            speedup = base / times.mean()
            rows.append({"task": task, "workers": n,
                         "mean_time_s": round(times.mean(), 2),
                         "median_time_s": round(times.median(), 2),
                         "speedup": round(speedup, 2),
                         "efficiency": round(speedup / n, 2)})
    table = pd.DataFrame(rows)
    table.to_csv("benchmark_summary.csv", index=False)
    print(table)

    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    for task in table["task"].unique():
        part = table[table["task"] == task]
        ax[0].plot(part["workers"], part["mean_time_s"], marker="o", label=task)
        ax[1].plot(part["workers"], part["speedup"], marker="o", label=task)
    ax[1].plot(WORKERS, WORKERS, "k--", label="ideal")
    ax[0].set(title="Execution time (average of 3 runs)", xlabel="workers", ylabel="seconds")
    ax[1].set(title="Speedup", xlabel="workers", ylabel="speedup")
    ax[0].legend()
    ax[1].legend()
    plt.tight_layout()
    plt.savefig("benchmark_chart.png", dpi=150)
    print("saved benchmark_summary.csv and benchmark_chart.png")


rows = []
for n in WORKERS:
    run_job(n, 0)    # warm-up run, not counted
    for run in range(1, RUNS + 1):
        timings = run_job(n, run)
        if timings:
            for task in CONFIG["tasks"]:
                rows.append({"workers": n, "run": run, "task": task, "time_s": timings[task]})
        pd.DataFrame(rows).to_csv("benchmark_runs.csv", index=False)

make_report()
