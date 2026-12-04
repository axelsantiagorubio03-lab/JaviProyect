from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder \
    .appName("Proyecto4_Logs_Streaming") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Expresión regular adaptada para Spark SQL (nota la doble barra invertida \\)
patron_sql = r'^(\S+) - - \[(.*?)\] "(\S+) (\S+) (\S+)" (\d+) (\S+)'

# 1. Leer flujo de texto desde la carpeta ENTRADA/
df_stream_crudo = spark.readStream \
    .format("text") \
    .option("maxFilesPerTrigger", 2) \
    .load("./ENTRADA/")

# 2. Extraer campos usando regexp_extract y filtrar líneas que no hagan match
df_parseado = df_stream_crudo.select(
    F.regexp_extract("value", patron_sql, 1).alias("ip"),
    F.regexp_extract("value", patron_sql, 2).alias("fecha"),
    F.regexp_extract("value", patron_sql, 3).alias("metodo"),
    F.regexp_extract("value", patron_sql, 4).alias("ruta"),
    F.regexp_extract("value", patron_sql, 6).cast("int").alias("status"),
    F.when(F.regexp_extract("value", patron_sql, 7) == "-", 0)
     .otherwise(F.regexp_extract("value", patron_sql, 7).cast("int")).alias("bytes")
).filter(F.col("ip") != "")  # Si el regex falla, regexp_extract devuelve ""

# 3. Agregación en tiempo real: Conteo de códigos de estado y rutas con más errores
df_errores_stream = df_parseado \
    .filter(F.col("status") >= 400) \
    .groupBy("ruta", "status") \
    .agg(F.count("*").alias("total_errores")) \
    .orderBy(F.desc("total_errores")) \
    .limit(10)

# 4. Escribir resultado en consola con trigger de 10 segundos
query = df_errores_stream.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", False) \
    .trigger(processingTime="10 seconds") \
    .start()

query.awaitTermination()