# Informe de laboratorio

## Apache Airflow en Windows con WSL2 y Docker

**Pipeline ETL con arquitectura Medallion**

**Integrantes**

- Sergio Luis Pantoja Lasso
- Luis Gerardo Restrepo
- Dilmer Gutierrez

**Fecha:** 26 de noviembre de 2026  
**Repositorio:** [apache-airflow-etl-medallon](https://github.com/SergioPantoja97/apache-airflow-etl-medallon)

---

## Resumen ejecutivo

En este laboratorio se configuró Apache Airflow 3.3.2 en Windows utilizando Docker Desktop con el backend WSL2. Se implementó y ejecutó un pipeline ETL de ejemplo para datos de estudiantes, organizado en las capas Bronze, Silver y Gold.

El flujo se definió como un DAG de cuatro tareas dependientes: validación de datos de entrada, limpieza, integración y generación de un archivo CSV final. La ejecución manual del DAG terminó en estado `success` y produjo cuatro registros en `warehouse_students.csv`. La API de Airflow respondió con HTTP 200 y los servicios principales de la plataforma reportaron estado saludable.

## 1. Introducción

Apache Airflow permite definir, programar y monitorear flujos de trabajo mediante DAGs (grafos dirigidos acíclicos). Cada tarea representa una unidad de trabajo y las dependencias establecen el orden en que se ejecuta.

En Windows, Airflow se ejecutó en contenedores Linux a través de Docker Desktop y WSL2. Docker Compose coordinó Airflow y sus servicios de soporte, evitando instalar sus componentes directamente en Windows.

## 2. Objetivos

### Objetivo general

Implementar y validar un pipeline ETL orquestado con Apache Airflow en Windows mediante Docker Desktop y WSL2.

### Objetivos específicos

- Configurar Airflow y sus servicios de soporte mediante Docker Compose.
- Crear un DAG con tareas encadenadas para procesar datos de ejemplo.
- Aplicar transformaciones simples siguiendo las capas Bronze, Silver y Gold.
- Ejecutar el flujo y verificar su estado y los archivos generados.

## 3. Entorno tecnológico

| Componente | Versión o configuración |
|---|---|
| Sistema anfitrión | Windows |
| Backend Linux | WSL2, distribución `docker-desktop` |
| Docker Engine | 29.9.2 |
| Docker Compose | 5.6.1 |
| Apache Airflow | 3.3.2 |
| Executor | CeleryExecutor |
| Base de metadatos de Airflow | PostgreSQL 16 |
| Broker de tareas | Redis 7.2 |
| Procesamiento de datos | Python y pandas |

## 4. Arquitectura de la solución

Docker Compose inicia los componentes de Airflow y sus dependencias:

- **API server:** expone la interfaz web y la API en el puerto `8080`.
- **Scheduler:** coordina la programación y ejecución de tareas.
- **DAG processor:** analiza y carga las definiciones de los DAGs.
- **Worker:** ejecuta tareas mediante Celery.
- **Triggerer:** administra tareas diferibles.
- **PostgreSQL:** almacena metadatos y estados de Airflow.
- **Redis:** actúa como broker de mensajes para Celery.

El directorio `medallon/` del proyecto se monta dentro de los contenedores en `/opt/airflow/medallon`, haciendo accesibles el código ETL y los archivos de datos al DAG.

## 5. Descripción del pipeline ETL

El DAG se identifica como `medallon_etl_students`. Su programación es manual (`schedule=None`) y no realiza ejecuciones retrospectivas (`catchup=False`).

```text
validar_bronze
      ↓
transformar_a_silver
      ↓
integrar_a_gold
      ↓
cargar_datawarehouse
```

### 5.1 Bronze: validación

Se comprueba la existencia de dos archivos CSV de entrada:

- `students_basic.csv`
- `students_historical_gp.csv`

Los archivos de ejemplo contienen cuatro registros cada uno. Si falta un archivo requerido, la tarea genera un error explícito y detiene la continuación del flujo.

### 5.2 Silver: limpieza

Los CSV se leen con pandas. La transformación convierte las columnas de texto a cadenas y elimina espacios al inicio y al final, quita filas duplicadas y aplica `dropna(how="all")` para descartar filas compuestas únicamente por valores nulos que permanezcan tras la limpieza. Los resultados se escriben en:

- `medallon/data/silver/silver_students.csv`
- `medallon/data/silver/silver_historical.csv`

### 5.3 Gold: integración

Las tablas Silver se unen mediante `student_id`. Para cada estudiante se calcula `average_grade` como la media de `grade` y `historical_gp`. El resultado intermedio se escribe en `medallon/data/gold/gold_data.csv`.

### 5.4 Carga

La tarea final escribe el resultado en `medallon/data/gold/warehouse_students.csv`. En este laboratorio, el “data warehouse” de salida es un archivo CSV local; no se configuró un motor de base de datos analítica separado.

## 6. Procedimiento de ejecución

Desde PowerShell, en la raíz del proyecto:

1. Crear la configuración local a partir de la plantilla:

   ```powershell
   Copy-Item .env.example .env
   ```

2. Editar `.env`: reemplazar `FERNET_KEY` por una clave propia y cambiar `_AIRFLOW_WWW_USER_PASSWORD`. Se puede generar una clave Fernet con Python:

   ```powershell
   python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
   ```

3. Construir la imagen personalizada, inicializar Airflow e iniciar los servicios:

   ```powershell
   docker compose build
   docker compose up airflow-init
   docker compose up -d
   ```

4. Abrir `http://localhost:8080`, autenticarse con las credenciales definidas en `.env` y activar el DAG `medallon_etl_students`. También se puede ejecutar desde PowerShell:

   ```powershell
   docker compose exec -T airflow-scheduler airflow dags unpause medallon_etl_students
   docker compose exec -T airflow-scheduler airflow dags trigger medallon_etl_students
   docker compose exec -T airflow-scheduler airflow dags list-runs medallon_etl_students -o json
   ```

5. Para detener los servicios:

   ```powershell
   docker compose down
   ```

## 7. Resultados y validación

| Validación | Resultado |
|---|---|
| `docker compose config --quiet` | Configuración válida |
| Construcción de la imagen personalizada | Completada |
| Inicialización (`airflow-init`) | Completada correctamente |
| Estado de los servicios principales | Saludable |
| Endpoint `/api/v2/monitor/health` | HTTP 200 |
| Descubrimiento del DAG | `medallon_etl_students` reconocido |
| Ejecución manual más reciente | `success` |
| Filas del archivo final | 4 registros |

Promedios obtenidos en la salida del warehouse:

| Identificador | Estudiante | Promedio |
|---:|---|---:|
| 1001 | Ana Perez | 4.15 |
| 1002 | Juan Gomez | 3.75 |
| 1003 | Laura Ruiz | 4.45 |
| 1004 | Carlos Diaz | 3.85 |

Los resultados Silver y Gold se generan al ejecutar el DAG y se excluyen del control de versiones para evitar versionar archivos de salida. Los CSV de Bronze son los datos de entrada de ejemplo incluidos en el proyecto.

## 8. Conclusiones

- Docker Desktop con backend WSL2 permitió ejecutar Airflow en Windows usando contenedores Linux.
- El DAG separa el procesamiento en tareas con dependencias explícitas, lo que facilita observar el estado y diagnosticar fallos por etapa.
- La ejecución validada completó la cadena Bronze → Silver → Gold → carga y generó un resultado final de cuatro registros.
- Para un uso productivo sería necesario reemplazar el almacenamiento CSV por un destino de datos adecuado y fortalecer la gestión de credenciales, permisos, observabilidad y respaldos.

## 9. Seguridad y alcance

Esta configuración está destinada a aprendizaje y ejecución local, no a producción. El archivo `.env` contiene credenciales y una clave Fernet, por lo que se excluye de Git; únicamente se publica `.env.example` como plantilla. Se deben reemplazar los valores de ejemplo antes de iniciar una instalación nueva. Los datos incluidos son de demostración.

## 10. Referencias

1. Núñez Velasco, Juan Manuel. “Apache Airflow en Windows con WSL2 y Docker: tutorial paso a paso para orquestar un pipeline ETL 2026”. [Medium](https://medium.com/@juanmanuel.nunezv/apache-airflow-en-windows-con-wsl2-y-docker-tutorial-paso-a-paso-para-orquestar-un-pipeline-etl-1fe62f159d7e).
2. Apache Airflow. [Running Airflow in Docker](https://airflow.apache.org/docs/apache-airflow/stable/howto/docker-compose/index.html).
3. Código fuente del laboratorio: [GitHub — apache-airflow-etl-medallon](https://github.com/SergioPantoja97/apache-airflow-etl-medallon).
