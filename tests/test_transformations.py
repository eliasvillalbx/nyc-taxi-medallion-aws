import json
import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
from pyspark.sql.window import Window


@pytest.fixture(scope="session")
def spark():
    """Crea una sesión ligera de Spark solo para las pruebas."""
    session = (
        SparkSession.builder.master("local[1]")
        .appName("PySpark_Unit_Tests")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_silver_cleaning_and_deduplication(spark, tmp_path):
    """Verifica que se eliminen viajes inválidos (tarifa <= 0) y registros duplicados."""
    # 1. Creamos un archivo JSON temporal (evita cloudpickle en Python 3.13 y valida lectura real)
    sample_records = [
        {
            "vendor_id": 1,
            "pickup_datetime": "2024-01-15 10:00:00",
            "dropoff_datetime": "2024-01-15 10:15:00",
            "trip_distance": 2.5,
            "pickup_location_id": 100,
            "dropoff_location_id": 200,
            "total_amount": 15.0,
            "ingestion_timestamp": "2024-01-16 08:00:00",
        },
        {
            # Registro duplicado con ingestion_timestamp más reciente
            "vendor_id": 1,
            "pickup_datetime": "2024-01-15 10:00:00",
            "dropoff_datetime": "2024-01-15 10:15:00",
            "trip_distance": 2.5,
            "pickup_location_id": 100,
            "dropoff_location_id": 200,
            "total_amount": 15.0,
            "ingestion_timestamp": "2024-01-16 09:00:00",
        },
        {
            # Registro inválido (tarifa negativa)
            "vendor_id": 2,
            "pickup_datetime": "2024-01-15 11:00:00",
            "dropoff_datetime": "2024-01-15 11:10:00",
            "trip_distance": 1.2,
            "pickup_location_id": 101,
            "dropoff_location_id": 202,
            "total_amount": -5.0,
            "ingestion_timestamp": "2024-01-16 08:00:00",
        },
    ]

    test_file = tmp_path / "sample_trips.json"
    test_file.write_text("\n".join(json.dumps(r) for r in sample_records), encoding="utf-8")

    # 2. Definimos un esquema explícito (StructType) evitando inferSchema
    schema = StructType([
        StructField("vendor_id", IntegerType(), True),
        StructField("pickup_datetime", StringType(), True),
        StructField("dropoff_datetime", StringType(), True),
        StructField("trip_distance", DoubleType(), True),
        StructField("pickup_location_id", IntegerType(), True),
        StructField("dropoff_location_id", IntegerType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("ingestion_timestamp", StringType(), True),
    ])

    df = (
        spark.read.schema(schema)
        .json(str(test_file))
        .withColumn("pickup_datetime", F.to_timestamp("pickup_datetime"))
        .withColumn("dropoff_datetime", F.to_timestamp("dropoff_datetime"))
        .withColumn("ingestion_timestamp", F.to_timestamp("ingestion_timestamp"))
    )

    # 3. Aplicamos las mismas reglas de filtrado y deduplicación de Silver
    df_filtered = df.filter(
        (F.col("dropoff_datetime") > F.col("pickup_datetime"))
        & (F.col("trip_distance") > 0)
        & (F.col("total_amount") > 0)
    )

    window_spec = Window.partitionBy(
        "vendor_id", "pickup_datetime", "dropoff_datetime",
        "pickup_location_id", "dropoff_location_id", "total_amount"
    ).orderBy(F.col("ingestion_timestamp").desc())

    df_result = (
        df_filtered.withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    # 4. Validamos que solo sobreviva 1 registro limpio
    assert df_result.count() == 1