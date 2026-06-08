#!/usr/bin/env python3
"""
Spark standalone-cluster smoke test.
 
Run it (master pinned at submit time, NOT in this script):
 
docker compose exec spark-master \
    /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 \
    /opt/spark/scripts/smoke_test.py
 
Exit code 0 means the cluster answered and all assertions passed.
Non-zero means something failed, so this is usable as a CI-style gate.
"""
 
import sys
import time
 
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, DoubleType
 
 
EXECUTOR_WAIT_SECONDS = 30
EXECUTOR_POLL_INTERVAL = 1.0
 
DATASAURUS_PATH = "/opt/spark/user-data/datasaurus.csv"
DATASAURUS_EXPECTED_DATASETS = 13
DATASAURUS_EXPECTED_ROWS_PER_DATASET = 142
DATASAURUS_EXPECTED_TOTAL_ROWS = DATASAURUS_EXPECTED_DATASETS * DATASAURUS_EXPECTED_ROWS_PER_DATASET
DATASAURUS_STAT_TOLERANCE = 0.1
 
DATASAURUS_EXPECTED_MEAN_X = 54.26
DATASAURUS_EXPECTED_MEAN_Y = 47.83
DATASAURUS_EXPECTED_STD_X = 16.76
DATASAURUS_EXPECTED_STD_Y = 26.93

SCHEMA = StructType([
    StructField('dataset', StringType(), False),
    StructField('x', DoubleType(), False),
    StructField('y', DoubleType(), False)
])
 

def block_manager_count(sc):
    """
    Number of live block managers known to the driver, INCLUDING the driver.
 
    PySpark's StatusTracker exposes job and stage info but not executor info, so
    we drop to the JVM SparkContext via py4j. getExecutorMemoryStatus() returns a
    map keyed by host:port whose size counts the driver plus every registered
    executor. A size greater than 1 therefore means a real executor checked in.
    """
    jvm_sc = sc._jsc.sc()
    return jvm_sc.getExecutorMemoryStatus().size()
 
 
def poll_block_manager_count(sc, minimum_total=2, timeout=EXECUTOR_WAIT_SECONDS):
    """Poll until total block managers (driver plus executors) reaches minimum_total.
    Returns the final count regardless of whether the threshold was met."""
    deadline = time.time() + timeout
    count = block_manager_count(sc)
    while count < minimum_total and time.time() < deadline:
        time.sleep(EXECUTOR_POLL_INTERVAL)
        count = block_manager_count(sc)
    return count
 
 
def check(condition, ok_msg, fail_msg, failures):
    if condition:
        print(f"[ OK ] {ok_msg}")
    else:
        print(f"[FAIL] {fail_msg}")
        failures.append(fail_msg)
 
 
def main():
    spark = (
        SparkSession.builder
        .appName("standalone-smoke-test")  # type: ignore
        .getOrCreate()
    )
    sc = spark.sparkContext
 
    failures = []
 
    # ------------------------------------------------------------------
    # Step 1 (assertion layer 1): master string is not local[*].
    # Checked before running any action so a local-mode pass does not print
    # a misleading [ OK ] for the distributed action below.
    # ------------------------------------------------------------------
    master = sc.master
    if master.startswith("local"):
        msg = f"master is '{master}' -- job would run locally, not on the cluster"
        failures.append(msg)
        print(f"[FAIL] master = {master} (local mode)")
        # Abort early: remaining checks are meaningless in local mode.
        print("-" * 60)
        print("RESULT: FAIL (aborting -- not connected to standalone cluster)")
        spark.stop()
        sys.exit(1)
    else:
        print(f"[ OK ] master = {master}")
 
    # ------------------------------------------------------------------
    # Step 2: run a trivial distributed action.
    # Forces the scheduler to allocate an executor before we query executor
    # count, fixing the race where a bare count query on startup catches zero.
    # ------------------------------------------------------------------
    expected = 100
    actual = sc.parallelize(range(expected), numSlices=4).count()
    check(
        actual == expected,
        f"distributed action ran: counted {actual} elements",
        f"distributed action returned {actual}, expected {expected}",
        failures,
    )
 
    # ------------------------------------------------------------------
    # Step 3 (assertion layer 2): a real executor registered.
    # local mode has only the driver (count == 1). Standalone adds at least
    # one executor (count > 1).
    # ------------------------------------------------------------------
    total = poll_block_manager_count(sc, minimum_total=2)
    executors = total - 1
    check(
        executors >= 1,
        f"{executors} executor(s) registered (driver + {executors} = {total})",
        (
            f"no executor registered within {EXECUTOR_WAIT_SECONDS}s "
            f"(block managers = {total}, i.e. driver only)"
        ),
        failures,
    )
 
    # ------------------------------------------------------------------
    # Step 4: load the Datasaurus Dozen CSV and assert its known properties.
    #
    # The Datasaurus Dozen is 13 datasets that look completely different when
    # plotted but share identical summary statistics. This makes it ideal for
    # deterministic assertions: if the numbers are wrong, something is broken
    # in CSV parsing, type inference, or the Spark aggregation path.
    # ------------------------------------------------------------------
    df = spark.read.csv(
        DATASAURUS_PATH,
        header=True,
        schema=SCHEMA,
    )
 
    print("      CSV schema:")
    for field in df.schema.fields:
        print(f"        {field.name}: {field.dataType}")
 
    total_rows = df.count()
    check(
        total_rows == DATASAURUS_EXPECTED_TOTAL_ROWS,
        f"CSV loaded: {total_rows} rows",
        f"expected {DATASAURUS_EXPECTED_TOTAL_ROWS} rows, got {total_rows}",
        failures,
    )
 
    dataset_count = df.select("dataset").distinct().count()
    check(
        dataset_count == DATASAURUS_EXPECTED_DATASETS,
        f"{dataset_count} datasets present",
        f"expected {DATASAURUS_EXPECTED_DATASETS} datasets, got {dataset_count}",
        failures,
    )
 
    stats = (
        df.groupBy("dataset")
        .agg(
            F.count("x").alias("n"),
            F.round(F.mean("x"), 2).alias("mean_x"),
            F.round(F.mean("y"), 2).alias("mean_y"),
            F.round(F.stddev_samp("x"), 2).alias("std_x"),
            F.round(F.stddev_samp("y"), 2).alias("std_y"),
        )
        .collect()
    )
 
    stat_failures = []
    for row in stats:
        if row["n"] != DATASAURUS_EXPECTED_ROWS_PER_DATASET:
            stat_failures.append(
                f"{row['dataset']}: n={row['n']}, expected {DATASAURUS_EXPECTED_ROWS_PER_DATASET}"
            )
        if abs(row["mean_x"] - DATASAURUS_EXPECTED_MEAN_X) > DATASAURUS_STAT_TOLERANCE:
            stat_failures.append(
                f"{row['dataset']}: mean_x={row['mean_x']}, expected ~{DATASAURUS_EXPECTED_MEAN_X}"
            )
        if abs(row["mean_y"] - DATASAURUS_EXPECTED_MEAN_Y) > DATASAURUS_STAT_TOLERANCE:
            stat_failures.append(
                f"{row['dataset']}: mean_y={row['mean_y']}, expected ~{DATASAURUS_EXPECTED_MEAN_Y}"
            )
        if abs(row["std_x"] - DATASAURUS_EXPECTED_STD_X) > DATASAURUS_STAT_TOLERANCE:
            stat_failures.append(
                f"{row['dataset']}: std_x={row['std_x']}, expected ~{DATASAURUS_EXPECTED_STD_X}"
            )
        if abs(row["std_y"] - DATASAURUS_EXPECTED_STD_Y) > DATASAURUS_STAT_TOLERANCE:
            stat_failures.append(
                f"{row['dataset']}: std_y={row['std_y']}, expected ~{DATASAURUS_EXPECTED_STD_Y}"
            )
 
    if stat_failures:
        for f in stat_failures:
            failures.append(f)
            print(f"[FAIL] {f}")
    else:
        print(f"[ OK ] all {DATASAURUS_EXPECTED_DATASETS} datasets pass mean/stddev assertions")
 
    print("-" * 60)
    if failures:
        print("RESULT: FAIL")
        for f in failures:
            print(f"  - {f}")
        spark.stop()
        sys.exit(1)
 
    print("RESULT: PASS (driver reached the standalone cluster, a worker ran a task, CSV assertions passed)")
    spark.stop()
    sys.exit(0)
 
 
if __name__ == "__main__":
    main()
 