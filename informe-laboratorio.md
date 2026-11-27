# Informe de laboratorio: Apache Airflow con WSL2 y Docker

## 1. Objetivo

Configurar Apache Airflow en Windows mediante Docker Desktop con backend WSL2 y ejecutar un pipeline ETL de ejemplo con arquitectura Medallion (Bronze, Silver y Gold).

## Integrantes

- Sergio Luis Pantoja Lasso
- Luis Gerardo Restrepo
- Dilmer Gutierrez

## 2. Entorno utilizado

- Sistema anfitrión: Windows con Docker Desktop y WSL2.
- Distribución WSL detectada: `docker-desktop`, versión 2.
- Docker Engine: 29.9.2.
- Docker Compose: 5.6.1.
- Apache Airflow: 3.3.2.
- Servicios de soporte: PostgreSQL 16 y Redis 7.2.
- Executor: CeleryExecutor.

## 3. Arquitectura implementada

Docker Compose inicia los servicios de Airflow (API server, scheduler, DAG processor, triggerer y worker), PostgreSQL para metadatos y Redis como broker de Celery. El código y los archivos de datos del ETL se montan desde `medallon/` en `/opt/airflow/medallon` dentro de los contenedores.

## 4. Pipeline ETL

El DAG `medallon_etl_students` contiene cuatro tareas secuenciales:

1. **Bronze — validar:** verifica y lee los dos CSV de entrada.
2. **Silver — transformar:** limpia texto, elimina duplicados y guarda las tablas depuradas.
3. **Gold — integrar:** une los datos de estudiantes e históricos y calcula el promedio.
4. **Carga:** escribe la tabla final del warehouse en CSV.

Los datos de ejemplo incluyen cuatro estudiantes. El resultado se guarda en `medallon/data/gold/warehouse_students.csv`. Las capas Silver y Gold son salidas generadas y no se versionan; Bronze contiene los datos de entrada de ejemplo.

## 5. Preparación y ejecución

Desde PowerShell, en la carpeta del proyecto:

```powershell
Copy-Item .env.example .env
```

Editar `.env` antes del primer inicio: generar una clave Fernet local y reemplazar `FERNET_KEY`; cambiar también `_AIRFLOW_WWW_USER_PASSWORD`. Se puede generar una clave con Python:

```powershell
python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

Construir la imagen, inicializar Airflow e iniciar los servicios:

```powershell
docker compose build
docker compose up airflow-init
docker compose up -d
```

Abrir `http://localhost:8080`, iniciar sesión con las credenciales definidas en `.env` y activar/ejecutar `medallon_etl_students`. Alternativamente, desde PowerShell:

```powershell
docker compose exec -T airflow-scheduler airflow dags unpause medallon_etl_students
docker compose exec -T airflow-scheduler airflow dags trigger medallon_etl_students
docker compose exec -T airflow-scheduler airflow dags list-runs medallon_etl_students -o json
```

## 6. Validación realizada

- `docker compose config --quiet`: configuración válida.
- Imagen personalizada de Airflow construida.
- `airflow-init`: finalizó correctamente.
- Contenedores de Airflow, PostgreSQL y Redis: activos; servicios principales con estado saludable.
- API de Airflow: respuesta HTTP 200 en `/api/v2/monitor/health`.
- DAG: detectado por Airflow y ejecutado manualmente con estado `success`.
- Resultado: cuatro registros escritos en `warehouse_students.csv`; promedios calculados de 4.15, 3.75, 4.45 y 3.85.

## 7. Estructura entregada

```text
.
├── dags/medallon_etl_dag.py
├── medallon/
│   ├── data/bronze/
│   └── src/
├── Dockerfile
├── docker-compose.yaml
├── requirements-airflow.txt
├── .env.example
└── informe-laboratorio.md
```

## 8. Consideraciones

Esta configuración es para aprendizaje y ejecución local, no para producción. No versionar `.env`: contiene la clave Fernet y credenciales. Antes de compartir el repositorio, reemplazar la contraseña de ejemplo y generar una clave Fernet propia. Los CSV Gold contienen resultados derivados y se regeneran al ejecutar el DAG.

## 9. Referencia

Núñez Velasco, Juan Manuel. “Apache Airflow en Windows con WSL2 y Docker: tutorial paso a paso para orquestar un pipeline ETL 2026”. [Medium](https://medium.com/@juanmanuel.nunezv/apache-airflow-en-windows-con-wsl2-y-docker-tutorial-paso-a-paso-para-orquestar-un-pipeline-etl-1fe62f159d7e).
