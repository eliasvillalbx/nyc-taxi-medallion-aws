from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_spark_session() -> SparkSession:
    """Inicializa la sesión de Spark para las agregaciones Gold."""
    return (
        SparkSession.builder.appName("NYC_Taxi_Gold_Aggregations")
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .getOrCreate()
    )


def run_gold_aggregations(spark: SparkSession, silver_path: str, gold_base_path: str) -> None:
    print(f"1. Leyendo datos limpios desde Capa Silver: {silver_path}")
    df_silver = spark.read.parquet(silver_path)

    # ---------------------------------------------------------
    # TABLA GOLD 1: Resumen Diario de Ingresos y Viajes
    # ---------------------------------------------------------
    print("2. Construyendo tabla Gold 1: daily_revenue_summary...")
    df_daily_summary = (
        df_silver.withColumn("trip_date", F.to_date("pickup_datetime"))
        .groupBy("trip_date")
        .agg(
            F.count("*").alias("total_trips"),
            F.sum("passenger_count").alias("total_passengers"),
            F.round(F.avg("trip_distance"), 2).alias("avg_trip_distance_miles"),
            F.round(F.avg("trip_duration_minutes"), 2).alias("avg_duration_minutes"),
            F.round(F.sum("fare_amount"), 2).alias("total_fare_revenue"),
            F.round(F.sum("tip_amount"), 2).alias("total_tips"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg((F.col("tip_amount") / F.col("fare_amount")) * 100), 2).alias("avg_tip_percentage"),
        )
        .orderBy("trip_date")
    )

    daily_output = f"{gold_base_path}/daily_revenue_summary"
    df_daily_summary.write.mode("overwrite").parquet(daily_output)
    print(f"   -> Guardada en: {daily_output} ({df_daily_summary.count()} días procesados)")

    # Mostramos una vista previa de los primeros 5 días en consola
    df_daily_summary.show(5, truncate=False)

    # ---------------------------------------------------------
    # TABLA GOLD 2: Rendimiento por Zona y Método de Pago
    # ---------------------------------------------------------
    print("3. Construyendo tabla Gold 2: pickup_zone_performance...")
    df_zone_performance = (
        df_silver.withColumn(
            "payment_method",
            F.when(F.col("payment_type") == 1, "Credit Card")
            .when(F.col("payment_type") == 2, "Cash")
            .when(F.col("payment_type") == 3, "No Charge")
            .when(F.col("payment_type") == 4, "Dispute")
            .otherwise("Other"),
        )
        .groupBy("pickup_location_id", "payment_method")
        .agg(
            F.count("*").alias("total_trips"),
            F.round(F.avg("total_amount"), 2).alias("avg_ticket_amount"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip_amount"),
        )
        .orderBy(F.col("total_revenue").desc())
    )

    zone_output = f"{gold_base_path}/pickup_zone_performance"
    df_zone_performance.write.mode("overwrite").parquet(zone_output)
    print(f"   -> Guardada en: {zone_output} ({df_zone_performance.count()} combinaciones zona/pago)")

    df_zone_performance.show(5, truncate=False)
    print("¡Agregaciones Gold completadas con éxito!")


if __name__ == "__main__":
    SILVER_INPUT_PATH = "data/warehouse/silver/yellow_taxi"
    GOLD_OUTPUT_BASE = "data/warehouse/gold"

    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    try:
        run_gold_aggregations(spark, SILVER_INPUT_PATH, GOLD_OUTPUT_BASE)
    finally:
        spark.stop()