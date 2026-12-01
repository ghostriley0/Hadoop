import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType, StructField, StructType


spark = SparkSession.builder.appName("BicingBarcelona").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "3")

esquema = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", LongType()),
    StructField("num_docks_available", LongType()),
    StructField("last_reported", LongType()),
])

mensajes = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "bicing_estaciones")
    .option("startingOffsets", "earliest")
    .load()
)

observaciones = (
    mensajes.select(
        F.from_json(F.col("value").cast("string"), esquema).alias("estacion"),
        "offset",
    )
    .select("estacion.*", "offset")
    .dropna()
)

# Cada estación conserva su reporte más reciente entre todos los lotes.
# Si last_reported coincide, gana el mayor offset de esa estación:
# su clave station_id la mantiene en la misma partición.
ultimas = observaciones.groupBy("station_id").agg(
    F.max(F.struct(
        "last_reported", "offset", "num_bikes_available", "num_docks_available"
    )).alias("ultima")
)


def guardar_indicadores(estaciones, lote):
    totales = estaciones.agg(
        F.count("*").alias("estaciones_analizadas"),
        F.sum("ultima.num_bikes_available").alias("bicicletas_disponibles"),
        F.sum("ultima.num_docks_available").alias("espacios_libres"),
    )
    capacidad = F.col("bicicletas_disponibles") + F.col("espacios_libres")
    indicadores = totales.select(
        F.date_format(
            F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'"
        ).alias("fecha_calculo_utc"),
        "*",
        F.when(
            capacidad > 0,
            F.round(100.0 * F.col("bicicletas_disponibles") / capacidad, 2),
        ).alias("porcentaje_ocupacion"),
    )

    # Un único cálculo en Spark alimenta la pantalla y el archivo JSON.
    fila = indicadores.first().asDict()
    if fila["estaciones_analizadas"] == 0:
        return

    salida = "/tmp/bicing_resultados/indicadores.json"
    os.makedirs(os.path.dirname(salida), exist_ok=True)
    contenido = json.dumps(fila, indent=2, sort_keys=True)
    with open(salida + ".tmp", "w") as archivo:
        archivo.write(contenido + "\n")
    os.replace(salida + ".tmp", salida)
    print("Indicadores Bicing Barcelona | lote {}".format(lote), flush=True)
    print(contenido, flush=True)


consulta = (
    ultimas.writeStream
    .outputMode("complete")
    .option("checkpointLocation", "hdfs://namenode:8020/curso/evaluacion_kafka/checkpoint_bicing")
    .trigger(processingTime="30 seconds")
    .foreachBatch(guardar_indicadores)
    .start()
)
consulta.awaitTermination()
