# Análisis de Logs de Servidor Web con Apache Spark (PySpark)

Procesamiento y análisis de un registro de accesos a un servidor web en formato Apache Common Log (~4.47 millones de registros) utilizando PySpark en procesamiento por lotes (Batch) y en tiempo real (Structured Streaming).

## Objetivos del Proyecto

- Parseo de datos no estructurados mediante RDDs y expresiones regulares, descartando registros corruptos.
- Conversión de RDDs a DataFrames con esquemas explícitos y manejo de valores nulos o atípicos.
- Uso de agregaciones y Window Functions para identificar patrones de tráfico, errores HTTP (4xx/5xx) y comportamiento anómalo de IPs.
- Adaptación del pipeline batch a Structured Streaming mediante micro-batches cada 10 segundos.

## Tecnologías y Requisitos

- Sistema Operativo: Linux Ubuntu
- Lenguaje: Python 3
- Motor de procesamiento: Apache Spark (PySpark)
- Dependencias: Java OpenJDK 11/17

## Estructura del Proyecto

- `analisis_logs.py`: Script principal (Batch) con RDDs, DataFrames, Window Functions y métricas.
- `streaming_logs.py`: Script Bonus con lectura continua usando Structured Streaming.
- `.gitignore`: Exclusión de entorno virtual, datasets pesados y carpetas temporales.
- `README.md`: Documentación del proyecto.

Nota: Las carpetas `DATOS/`, `ENTRADA/`, `TEMP_SPLITS/` y `venv/` están excluidas del repositorio por tamaño.

## Instalación y Ejecución

### 1. Preparar el entorno y descargar los datos

```bash
python3 -m venv venv
source venv/bin/activate
pip install pyspark

mkdir -p DATOS
wget "[https://raw.githubusercontent.com/josepgarcia/datos/main/access_log.gz](https://raw.githubusercontent.com/josepgarcia/datos/main/access_log.gz)" -P ./DATOS
