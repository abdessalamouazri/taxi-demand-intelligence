"""Schema of the JSON trips emitted by ingestion/producer/replay_trips.py."""
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType, StructField,
                               StructType)

_D, _I, _L, _S = DoubleType(), IntegerType(), LongType(), StringType()

LIVE_TRIP = StructType([StructField(n, t) for n, t in [
    ("VendorID", _I), ("tpep_pickup_datetime", _S), ("tpep_dropoff_datetime", _S),
    ("passenger_count", _L), ("trip_distance", _D), ("RatecodeID", _L),
    ("store_and_fwd_flag", _S), ("PULocationID", _I), ("DOLocationID", _I),
    ("payment_type", _L), ("fare_amount", _D), ("extra", _D), ("mta_tax", _D),
    ("tip_amount", _D), ("tolls_amount", _D), ("improvement_surcharge", _D),
    ("total_amount", _D), ("congestion_surcharge", _D), ("Airport_fee", _D),
    ("trip_id", _S), ("driver_id", _I), ("event_time", _S),
]])
