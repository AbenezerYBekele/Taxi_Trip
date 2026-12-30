"""Silver-layer transformations, kept out of the notebook so they can be unit tested."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

# The raw export uses "23/01/01 0:32"; the official TLC files use "2023-01-01 00:32:00".
TIMESTAMP_FORMATS = ["yy/MM/dd H:mm", "yyyy-MM-dd HH:mm:ss"]

# Bronze stores every column as a string. Columns not listed here stay strings.
INTEGER_COLUMNS = ["VendorID", "passenger_count", "RatecodeID", "PULocationID", "DOLocationID", "payment_type"]
DOUBLE_COLUMNS = [
    "trip_distance", "fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
    "improvement_surcharge", "total_amount", "congestion_surcharge", "airport_fee",
]


def _to_double(name: str) -> Column:
    return F.expr(f"try_cast(`{name}` AS DOUBLE)")


def _to_int(name: str) -> Column:
    # Go through DOUBLE because try_cast('1.0' AS INT) returns NULL.
    return F.expr(f"try_cast(try_cast(`{name}` AS DOUBLE) AS INT)")


def _to_timestamp(name: str) -> Column:
    # try_to_timestamp returns NULL on bad input; to_timestamp would fail the whole job.
    return F.coalesce(*[F.try_to_timestamp(F.col(name), F.lit(fmt)) for fmt in TIMESTAMP_FORMATS])


def deduplicate_trips(bronze: DataFrame) -> DataFrame:
    """Drop rows that match on every source column, ignoring the _ingestion metadata."""
    return bronze.dropDuplicates([c for c in bronze.columns if not c.startswith("_")])


def parse_trips(bronze: DataFrame) -> DataFrame:
    """Cast the string columns and add the pickup/dropoff time columns."""
    casts = {c.lower(): _to_int for c in INTEGER_COLUMNS} | {c.lower(): _to_double for c in DOUBLE_COLUMNS}
    typed = bronze.select(
        *[casts[c.lower()](c).alias(c) if c.lower() in casts else F.col(c) for c in bronze.columns]
    )
    return (
        typed
        .withColumn("pickup_time", _to_timestamp("tpep_pickup_datetime"))
        .withColumn("dropoff_time", _to_timestamp("tpep_dropoff_datetime"))
        .withColumn("pickup_hour", F.hour("pickup_time"))
        .withColumn("pickup_minute", F.minute("pickup_time"))
        .withColumn("dropoff_hour", F.hour("dropoff_time"))
        .withColumn("pickup_time_only", F.date_format("pickup_time", "HH:mm:ss"))
        .withColumn("dropoff_time_only", F.date_format("dropoff_time", "HH:mm:ss"))
        .withColumn(
            "trip_duration_minutes",
            F.round((F.unix_timestamp("dropoff_time") - F.unix_timestamp("pickup_time")) / 60, 2),
        )
    )


def add_rejection_reason(trips: DataFrame) -> DataFrame:
    """Add rejection_reason: the comma-separated failed rules, or NULL for a valid trip."""
    failed_rules = {
        "invalid_pickup_time": F.col("pickup_time").isNull(),
        "invalid_dropoff_time": F.col("dropoff_time").isNull(),
        "dropoff_before_pickup": F.col("dropoff_time") < F.col("pickup_time"),
        "missing_pickup_location": F.col("PULocationID").isNull(),
        "missing_dropoff_location": F.col("DOLocationID").isNull(),
        "non_positive_distance": F.coalesce(F.col("trip_distance") <= 0, F.lit(True)),
        "non_positive_total": F.coalesce(F.col("total_amount") <= 0, F.lit(True)),
    }
    reasons = F.concat_ws(",", *[F.when(failed, F.lit(name)) for name, failed in failed_rules.items()])
    return trips.withColumn("rejection_reason", F.nullif(reasons, F.lit("")))


def enrich_with_zones(trips: DataFrame, bronze_zones: DataFrame) -> DataFrame:
    """Add pickup and dropoff zone name and coordinates, keeping exactly one row per trip."""
    zones = bronze_zones.select(
        _to_int("LocationID").alias("LocationID"),
        "ZoneName",
        _to_double("Latitude").alias("Latitude"),
        _to_double("Longitude").alias("Longitude"),
    ).dropDuplicates(["LocationID"])  # a repeated LocationID would multiply trips and revenue

    def zones_for(prefix: str) -> DataFrame:
        return F.broadcast(zones.select(
            F.col("LocationID").alias(f"_{prefix}_id"),
            F.col("ZoneName").alias(f"{prefix}_zone"),
            F.col("Latitude").alias(f"{prefix}_latitude"),
            F.col("Longitude").alias(f"{prefix}_longitude"),
        ))

    return (
        trips
        .join(zones_for("pickup"), F.col("PULocationID") == F.col("_pickup_id"), "left")
        .join(zones_for("dropoff"), F.col("DOLocationID") == F.col("_dropoff_id"), "left")
        .drop("_pickup_id", "_dropoff_id")
    )
