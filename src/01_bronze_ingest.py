from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def create_spark_session() -> SparkSession:
    """Inicializa la sesión de Spark (el punto de entrada a PySpark)."""
    return (
        SparkSession.builder.appName("NYC_Taxi_Bronze_Ingestion")
        # Evita problemas de compatibilidad con fechas antiguas en Parquet
        .config("spark.sql.parquet.int96RebaseModeInWrite", "CORRECTED")
        .getOrCreate()
    )


def run_bronze_ingestion(spark: SparkSession, input_path: str, output_path: str) -> None:
    print(f"1. Leyendo datos crudos desde: {input_path}")
    # Leemos el archivo Parquet crudo (DataFrame = tabla distribuida en memoria)
    df_raw = spark.read.parquet(input_path)

    # Inspeccionamos cuántas filas llegaron y su estructura
    row_count = df_raw.count()
    print(f"   -> Registros leídos: {row_count:,}")
    df_raw.printSchema()

    print("2. Agregando columnas de auditoría (metadatos de ingesta)...")
    # withColumn crea una columna nueva. F.current_timestamp() pone la fecha/hora exacta de ejecución
    df_bronze = df_raw.withColumn(
        "ingestion_timestamp", F.current_timestamp()
    ).withColumn(
        "source_file", F.input_file_name()
    )

    print(f"3. Guardando en Capa Bronze (Parquet): {output_path}")
    # mode("overwrite") reemplaza la carpeta si vuelves a correr el script
    df_bronze.write.mode("overwrite").parquet(output_path)
    print("¡Ingesta Bronze completada con éxito!")


if __name__ == "__main__":
    # Rutas locales (cuando pasemos a AWS Glue, solo cambiaremos estas rutas a s3://...)
    RAW_DATA_PATH = "data/raw/yellow_tripdata_2024-01.parquet"
    BRONZE_OUTPUT_PATH = "data/warehouse/bronze/yellow_taxi"

    spark = create_spark_session()
    # Reduce el ruido de logs informativos en la consola para ver solo lo importante
    spark.sparkContext.setLogLevel("WARN")

    try:
        run_bronze_ingestion(spark, RAW_DATA_PATH, BRONZE_OUTPUT_PATH)
    finally:
        # Siempre cierra la sesión de Spark al terminar para liberar memoria RAM
        spark.stop()