import re
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# 1. Inicializar SparkSession
spark = SparkSession.builder \
    .appName("Proyecto4_Logs_Apache") \
    .master("local[*]") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .getOrCreate()

sc = spark.sparkContext
sc.setLogLevel("WARN")  # Reduce el ruido en consola

# --- ACTIVIDAD 1: Carga y parseo (RDD) ---
ruta_archivo = "./DATOS/access_log.gz"
rdd_crudo = sc.textFile(ruta_archivo)

# MODO DESARROLLO: Descomenta la siguiente línea para trabajar con una muestra del 1%
# rdd_trabajo = rdd_crudo.sample(withReplacement=False, fraction=0.01, seed=42)

# MODO PRODUCCIÓN: Dataset completo (4.4M de líneas)
rdd_trabajo = rdd_crudo

patron = re.compile(r'(\S+) - - \[(.*?)\] "(\S+) (\S+) (\S+)" (\d+) (\S+)')

def parsear_linea(linea):
    match = patron.match(linea)
    if not match:
        return None
    
    ip, fecha, metodo, ruta, protocolo, status, bytes_str = match.groups()
    # En logs de Apache, si no hay bytes transferidos aparece '-'
    bytes_int = int(bytes_str) if bytes_str.isdigit() else 0
    
    return (ip, fecha, metodo, ruta, protocolo, int(status), bytes_int)

# Aplicar parseo
rdd_parseado = rdd_trabajo.map(parsear_linea)

# Autoevaluación: Contar líneas totales vs descartadas (cacheamos para no leer el gz dos veces)
rdd_parseado.cache()
total_lineas = rdd_parseado.count()
rdd_valido = rdd_parseado.filter(lambda x: x is not None)
lineas_validas = rdd_valido.count()
descartadas = total_lineas - lineas_validas

print(f"\n--- MÉTRICAS DE PARSEO ---")
print(f"Total líneas procesadas: {total_lineas:,}")
print(f"Líneas válidas:          {lineas_validas:,}")
print(f"Líneas descartadas:      {descartadas:,} ({(descartadas/total_lineas)*100:.4f}%)\n")

# --- ACTIVIDAD 2: Convertir a DataFrame ---
esquema = StructType([
    StructField("ip", StringType(), True),
    StructField("fecha", StringType(), True),
    StructField("metodo", StringType(), True),
    StructField("ruta", StringType(), True),
    StructField("protocolo", StringType(), True),
    StructField("status", IntegerType(), True),
    StructField("bytes", IntegerType(), True)
])

df_logs = spark.createDataFrame(rdd_valido, schema=esquema)
df_logs.cache() # Guardamos en memoria RAM para acelerar las siguientes consultas

print("--- ESQUEMA DEL DATAFRAME ---")
df_logs.printSchema()

# --- ACTIVIDAD 3: Top 10 errores (4xx / 5xx) ---
print("--- TOP 10 RUTAS CON MÁS ERRORES (4xx / 5xx) ---")
top_errores = df_logs.filter(F.col("status") >= 400) \
    .groupBy("ruta", "status") \
    .agg(F.count("*").alias("total_errores")) \
    .orderBy(F.desc("total_errores")) \
    .limit(10)

top_errores.show(truncate=False)

# --- ACTIVIDAD 4: IPs sospechosas (Window Function) ---
print("--- TOP IPs SOSPECHOSAS (>100 peticiones y >50% errores) ---")
# Marcamos cada fila con 1 si es error (status >= 400) o 0 si no lo es
df_con_flag = df_logs.withColumn("es_error", F.when(F.col("status") >= 400, 1).otherwise(0))

# Definimos la ventana particionada por IP
ventana_ip = Window.partitionBy("ip")

df_ips_window = df_con_flag \
    .withColumn("total_peticiones", F.count("*").over(ventana_ip)) \
    .withColumn("total_errores", F.sum("es_error").over(ventana_ip)) \
    .select("ip", "total_peticiones", "total_errores").distinct() \
    .withColumn("porcentaje_errores", F.round((F.col("total_errores") / F.col("total_peticiones")) * 100, 2)) \
    .withColumn(
        "clasificacion",
        F.when((F.col("total_peticiones") > 100) & (F.col("porcentaje_errores") > 50.0), "sospechosa")
         .otherwise("normal")
    )

ips_sospechosas = df_ips_window.filter(F.col("clasificacion") == "sospechosa") \
    .orderBy(F.desc("total_peticiones"))

ips_sospechosas.show(20, truncate=False)

# --- ACTIVIDAD 5: Tráfico por hora ---
print("--- HISTOGRAMA DE TRÁFICO POR HORA ---")
# Formato de fecha en el log: "15/Jul/2009:14:58:59 -0700"
df_trafico_hora = df_logs \
    .withColumn("timestamp", F.to_timestamp(F.col("fecha"), "dd/MMM/yyyy:HH:mm:ss Z")) \
    .withColumn("hora", F.hour(F.col("timestamp"))) \
    .groupBy("hora") \
    .agg(F.count("*").alias("total_peticiones")) \
    .orderBy("hora")

df_trafico_hora.show(24)

# Liberar memoria y cerrar sesión
df_logs.unpersist()
rdd_parseado.unpersist()
spark.stop()