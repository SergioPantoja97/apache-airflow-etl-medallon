# Apache Airflow ETL Medallion

Laboratorio académico para ejecutar Apache Airflow 3.3.2 en Windows mediante Docker Desktop con backend WSL2. El pipeline procesa datos de estudiantes en capas Bronze, Silver y Gold.

## Integrantes

- Sergio Luis Pantoja Lasso
- Luis Gerardo Restrepo
- Dilmer Gutierrez

## Arquitectura

Docker Compose levanta Airflow con `CeleryExecutor`, PostgreSQL 16 y Redis 7.2. Los servicios principales son API server, scheduler, DAG processor, triggerer y worker.

El DAG `medallon_etl_students` ejecuta estas tareas en orden:

1. Valida los CSV de entrada en `medallon/data/bronze/`.
2. Limpia y escribe las tablas Silver.
3. Integra los datos y calcula el promedio en Gold.
4. Carga la tabla final en `medallon/data/gold/warehouse_students.csv`.

## Requisitos

- Windows con WSL2.
- Docker Desktop con el motor basado en WSL2 habilitado.
- Docker Compose v2 o compatible.

## Configuración

Desde PowerShell, en la carpeta raíz del proyecto:

```powershell
Copy-Item .env.example .env
```

Edita `.env` antes de iniciar los contenedores:

- Sustituye `FERNET_KEY` por una clave generada localmente.
- Sustituye `_AIRFLOW_WWW_USER_PASSWORD` por una contraseña propia.

Puedes generar la clave Fernet con Python:

```powershell
python -c "import base64, os; print(base64.urlsafe_b64encode(os.urandom(32)).decode())"
```

No publiques ni compartas `.env`; está excluido por `.gitignore`.

## Iniciar el laboratorio

```powershell
docker compose build
docker compose up airflow-init
docker compose up -d
```

Visita [http://localhost:8080](http://localhost:8080) e inicia sesión con el usuario y contraseña definidos en `.env`. Activa el DAG `medallon_etl_students` desde la interfaz, o ejecútalo desde PowerShell:

```powershell
docker compose exec -T airflow-scheduler airflow dags unpause medallon_etl_students
docker compose exec -T airflow-scheduler airflow dags trigger medallon_etl_students
docker compose exec -T airflow-scheduler airflow dags list-runs medallon_etl_students -o json
```

El archivo de salida del warehouse aparece en `medallon/data/gold/warehouse_students.csv`. Las capas Silver y Gold son generadas por el pipeline y no se versionan.

## Detener los servicios

```powershell
docker compose down
```

Para borrar también los datos persistidos de PostgreSQL, usa `docker compose down --volumes`; esto elimina la base de metadatos de Airflow y no es necesario para la operación normal.

## Informe

Consulta el [informe completo de entrega](entregables/informe-laboratorio-airflow.md) para ver los objetivos, la arquitectura, el procedimiento, los resultados y las conclusiones. El [informe técnico resumido](informe-laboratorio.md) también está disponible.

## Aviso

Proyecto educativo de uso local; la configuración Compose no está preparada para producción. Cambia las credenciales de ejemplo y usa una clave Fernet propia antes de ejecutar el stack.
