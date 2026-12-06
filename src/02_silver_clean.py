from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def create_spark_session() -> SparkSession:
    """Inicializa la sesión de Spark para la transformación Silver."""
    return (
        SparkSession.builder.appName("NYC_Taxi_Silver_Transformation")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .getOrCreate()
    )


def run_silver_transformation(spark: SparkSession, bronze_path: str, silver_path: str) -> None:
    print(f"1. Leyendo datos desde Capa Bronze: {bronze_path}")
    df_bronze = spark.read.parquet(bronze_path)
    initial_count = df_bronze.count()
    print(f"   -> Registros iniciales en Bronze: {initial_count:,}")

    print("2. Estandarizando nombres de columnas y tipos de datos...")
    df_standardized = df_bronze.select(
        F.col("VendorID").cast("int").alias("vendor_id"),
        F.col("tpep_pickup_datetime").cast("timestamp").alias("pickup_datetime"),
        F.col("tpep_dropoff_datetime").cast("timestamp").alias("dropoff_datetime"),
        F.coalesce(F.col("passenger_count"), F.lit(1)).cast("int").alias("passenger_count"),
        F.col("trip_distance").cast("double").alias("trip_distance"),
        F.col("PULocationID").cast("int").alias("pickup_location_id"),
        F.col("DOLocationID").cast("int").alias("dropoff_location_id"),
        F.col("payment_type").cast("int").alias("payment_type"),
        F.col("fare_amount").cast("double").alias("fare_amount"),
        F.col("tip_amount").cast("double").alias("tip_amount"),
        F.col("total_amount").cast("double").alias("total_amount"),
        F.col("ingestion_timestamp"),
    )

    print("3. Aplicando reglas de calidad de datos (filtrando registros inválidos)...")
    df_filtered = df_standardized.filter(
        (F.col("pickup_datetime").isNotNull())
        & (F.col("dropoff_datetime").isNotNull())
        & (F.col("dropoff_datetime") > F.col("pickup_datetime"))
        & (F.col("trip_distance") > 0)
        & (F.col("fare_amount") > 0)
        & (F.col("total_amount") > 0)
        # Filtramos fechas anómalas que suelen venir en el dataset de NYC (ej. años 2008 o 2099)
        & (F.year("pickup_datetime") == 2024)
        & (F.month("pickup_datetime") == 1)
    )

    print("4. Deduplicando viajes mediante Window Functions...")
    # Definimos una clave compuesta del viaje y ordenamos por ingestion_timestamp
    window_spec = Window.partitionBy(
        "vendor_id",
        "pickup_datetime",
        "dropoff_datetime",
        "pickup_location_id",
        "dropoff_location_id",
        "total_amount",
    ).orderBy(F.col("ingestion_timestamp").desc())

    df_deduped = (
        df_filtered.withColumn("row_num", F.row_number().over(window_spec))
        .filter(F.col("row_num") == 1)
        .drop("row_num")
    )

    print("5. Calculando métricas derivadas y columnas de partición (year, month)...")
    df_silver = (
        df_deduped.withColumn(
            "trip_duration_minutes",
            F.round(
                (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60.0,
                2,
            ),
        )
        .withColumn("year", F.year("pickup_datetime"))
        .withColumn("month", F.month("pickup_datetime"))
    )

    clean_count = df_silver.count()
    removed_count = initial_count - clean_count
    print(f"   -> Registros limpios en Silver: {clean_count:,} (Se descartaron {removed_count:,} sucios/duplicados)")

    print(f"6. Guardando en Capa Silver particionada por year/month: {silver_path}")
    (
        df_silver.write.mode("overwrite")
        .partitionBy("year", "month")
        .parquet(silver_path)
    )
    print("¡Transformación Silver completada con éxito!")


if __name__ == "__main__":
    BRONZE_INPUT_PATH = "data/warehouse/bronze/yellow_taxi"
    SILVER_OUTPUT_PATH = "data/warehouse/silver/yellow_taxi"

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        run_silver_transformation(spark, BRONZE_INPUT_PATH, SILVER_OUTPUT_PATH)
    finally:
        spark.stop()