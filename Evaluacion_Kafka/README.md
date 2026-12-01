# Bicing Barcelona · Disponibilidad y ocupación

**Estudiante:** Matías Marín  
**Asignatura:** Big Data · INACAP

[Ver el dashboard de Bicing Barcelona](https://datastudio.google.com/reporting/369eaf47-0483-484a-8365-41907457fe38)

## Ejecución

Se utilizó la infraestructura Docker del curso con Kafka, HDFS y Spark 2.4.0. Los siguientes comandos se ejecutan desde la terminal de EC2.

### 1. Captura y publicación en Kafka

Crear el tópico con tres particiones y factor de replicación 1:

```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic bicing_estaciones \
  --partitions 3 --replication-factor 1
```

Ejecutar el productor con el entorno Python que contiene `requests` y `kafka-python`:

```bash
cd ~/Hadoop/Evaluacion_Kafka
~/kafka_usgs/.venv/bin/python productor_citybikes.py
```

El productor consulta la API de Citybikes cada 60 segundos. Envía cada estación como un mensaje JSON con `station_id` como clave y muestra la partición y el offset confirmados por Kafka.

### 2. Procesamiento con Spark Structured Streaming

Con el productor activo, abrir una segunda terminal de EC2 y ejecutar:

```bash
cd ~/Hadoop/Evaluacion_Kafka
docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py
docker exec spark-master /spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.pyspark.driver.python=python3 \
  --conf spark.pyspark.python=python3 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 \
  /tmp/procesamiento_spark.py
```

Spark interpreta el JSON con un esquema explícito y conserva el reporte más reciente de cada estación según `last_reported`. Si dos reportes de la misma estación tienen la misma marca temporal, toma el de mayor offset. El checkpoint se guarda en `hdfs://namenode:8020/curso/evaluacion_kafka/checkpoint_bicing`.

### 3. Recuperación del resultado

Detener el productor con Ctrl+C. Cuando Spark muestre los indicadores del último lote, ejecutar en la terminal del productor:

```bash
cd ~/Hadoop/Evaluacion_Kafka
docker cp spark-master:/tmp/bicing_resultados/indicadores.json resultados/indicadores.json
cat resultados/indicadores.json
```

## Corte publicado

El 1 de diciembre de 2026 a las 19:10 UTC, Spark contabilizó **547 estaciones**, **4.215 bicicletas disponibles** y **9.332 espacios libres**. La ocupación fue **31,11 %**, calculada en Spark como `100 × bicicletas disponibles / (bicicletas disponibles + espacios libres)`.

Los valores de [indicadores.json](resultados/indicadores.json) se transfirieron a Google Sheets para visualizar el mismo corte en el dashboard.

## Evidencias

- [Kafka: confirmaciones de partición y offset](evidencias/kafka.png)
- [Spark: indicadores por lote](evidencias/spark.png)
