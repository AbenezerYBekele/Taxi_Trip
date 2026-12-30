"""Runs the real notebooks end to end on local Spark and Delta, with a stand-in for dbutils."""

import json
import sys
from pathlib import Path

import pytest
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession

NOTEBOOKS = Path(__file__).parents[1] / "notebooks"
sys.path.insert(0, str(NOTEBOOKS))

TRIPS = """\
VendorID,tpep_pickup_datetime,tpep_dropoff_datetime,passenger_count,trip_distance,PULocationID,DOLocationID,total_amount
1,23/01/01 0:32,23/01/01 0:40,1.0,0.97,1,2,14.30
1,23/01/01 0:32,23/01/01 0:40,1.0,0.97,1,2,14.30
2,2023-01-01 08:00:00,2023-01-01 08:30:00,2,5.5,1,999,30.00
2,23/01/01 13:05,23/01/01 13:05,1,0.1,999,1,5.00
1,not a date,23/01/01 1:00,1,2.0,1,2,10.00
1,23/01/01 2:00,23/01/01 1:00,1,2.0,1,2,10.00
1,23/01/01 3:00,23/01/01 3:10,1,0,1,2,-4.00
1,23/01/01 4:00,23/01/01 4:10,1,abc,,2,10.00
"""
# LocationID 1 is listed twice: it must not double the trips that start there.
ZONES = """\
LocationID,ZoneName,Latitude,Longitude
1,Airport,40.69,-74.17
1,Airport,40.69,-74.17
2,Midtown,40.75,-73.98
"""


class Widgets:
    def __init__(self, values):
        self.values = values

    def text(self, name, default):
        self.values.setdefault(name, default)

    def get(self, name):
        return self.values[name]


class DBUtils:
    def __init__(self, values):
        self.widgets = Widgets(values)


def run_notebook(spark, name, params):
    scope = {"spark": spark, "dbutils": DBUtils(dict(params)), "display": lambda df: df.collect()}
    for cell in json.loads((NOTEBOOKS / f"{name}_layer.ipynb").read_text())["cells"]:
        source = "".join(cell["source"])
        if cell["cell_type"] != "code":
            continue
        if source.startswith("%sql"):
            spark.sql(source.removeprefix("%sql")).collect()
        else:
            exec(source, scope)


def write_source(folder, trips):
    (folder / "taxi_trip_data_raw.csv").write_text(trips)
    (folder / "taxi_zone_lookup.csv").write_text(ZONES)


@pytest.fixture(scope="module")
def spark(tmp_path_factory):
    builder = (
        SparkSession.builder.master("local[2]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.sources.default", "delta")  # the default on Databricks
        .config("spark.sql.warehouse.dir", str(tmp_path_factory.mktemp("warehouse")))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
    )
    session = configure_spark_with_delta_pip(builder).getOrCreate()
    yield session
    session.stop()


@pytest.fixture(scope="module")
def pipeline(spark, tmp_path_factory):
    source = tmp_path_factory.mktemp("source")
    write_source(source, TRIPS)
    spark.sql("CREATE SCHEMA taxi_test")
    params = {"catalog": "spark_catalog", "schema": "taxi_test", "source_path": str(source)}
    for _ in range(2):  # the second run proves the pipeline can be rerun
        for name in ("bronze", "silver", "gold"):
            run_notebook(spark, name, params)
    return spark


def test_bronze_keeps_every_raw_row(pipeline):
    assert pipeline.table("bronze_taxi_trips").count() == 8


def test_silver_has_each_valid_trip_once(pipeline):
    rows = pipeline.table("silver_taxi_trips_enriched").orderBy("pickup_time").collect()
    assert [(r.pickup_hour, r.trip_duration_minutes, r.passenger_count) for r in rows] == [
        (0, 8.0, 1), (8, 30.0, 2), (13, 0.0, 1),
    ]
    assert [(r.pickup_zone, r.dropoff_zone) for r in rows] == [
        ("Airport", "Midtown"), ("Airport", None), (None, "Airport"),
    ]
    assert rows[0].pickup_latitude == 40.69


def test_quarantine_records_every_failed_rule(pipeline):
    reasons = {r.rejection_reason for r in pipeline.table("silver_taxi_trips_quarantine").collect()}
    assert reasons == {
        "invalid_pickup_time",
        "dropoff_before_pickup",
        "non_positive_distance,non_positive_total",
        "missing_pickup_location,non_positive_distance",
    }


def test_gold_totals(pipeline):
    def totals(table, key):
        return {r[key]: (round(r.total_revenue, 2), r.total_trips) for r in pipeline.table(table).collect()}

    assert totals("gold_zone_revenue", "pickup_zone") == {"Airport": (44.3, 2), "Unknown": (5.0, 1)}
    assert totals("gold_peak_hours", "pickup_hour") == {0: (14.3, 1), 8: (30.0, 1), 13: (5.0, 1)}
    assert totals("gold_time_of_day_revenue", "time_of_day") == {
        "Night": (14.3, 1), "Morning": (30.0, 1), "Afternoon": (5.0, 1),
    }
    hours = {(r.pickup_hour, r.dropoff_hour): r.total_trips for r in pipeline.table("gold_pickup_dropoff_time").collect()}
    assert hours == {(0, 0): 1, (8, 8): 1, (13, 13): 1}


def test_silver_fails_when_no_trip_is_valid(spark, tmp_path):
    header, *_ = TRIPS.splitlines()
    write_source(tmp_path, f"{header}\n1,bad,bad,1,1,1,2,10\n")
    spark.sql("CREATE SCHEMA taxi_bad")
    params = {"catalog": "spark_catalog", "schema": "taxi_bad", "source_path": str(tmp_path)}
    run_notebook(spark, "bronze", params)
    with pytest.raises(ValueError, match="No valid trips"):
        run_notebook(spark, "silver", params)
