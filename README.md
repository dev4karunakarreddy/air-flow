# Titanic ETL on Apache Airflow

Open [titanic_etl](http://localhost:8081/dags/titanic_etl) to see runs, task logs and retries. The UI binds to localhost on port 8081 so Kafka UI can keep 8080. Override AIRFLOW_UI_PORT in .env if needed.

The scheduler runs the DAG at midnight Asia/Kolkata with no historical backfill. The schedule requires the services to be running. Each run processes the complete bundled [Titanic CSV](https://github.com/datasciencedojo/datasets/blob/master/titanic.csv). Replace src/titanic/data/titanic.csv before triggering a new run to process an updated snapshot with the same schema.

## Start or trigger

From air-flow, start the existing Compose stack and enable the DAG once Airflow has discovered it.

```bash
docker compose up -d
docker compose exec airflow-scheduler airflow dags unpause titanic_etl
```

For an extra manual run, use Trigger in the UI or run this command.

```bash
docker compose exec airflow-scheduler airflow dags trigger titanic_etl
```

The Spark worker image is built from docker/Dockerfile. On a fresh checkout create titanic-output and grant the configured worker UID write access. For this rootless Podman setup the commands are `mkdir -p titanic-output` and `podman unshare chown 5000:0 titanic-output`.

## Task graph

The Celery worker launches a separate local Spark process with two threads per task. The tasks exchange files through the worker bind mount. Scaling across hosts would require shared storage.

| Task | Work | Result |
| --- | --- | --- |
| extract | Parse the CSV with typed columns | raw/ Parquet |
| clean | Remove exact duplicates, normalize text, estimate ages by class and sex, derive family size and deck | passengers/ Parquet |
| validate | Check IDs, age, fare, survival, sex, class, port and family size | Counts in task logs |
| report | Aggregate survival by class and sex after validation succeeds | survival/part-*.csv |

Each task logs its output directory under titanic-output. The folder name is the first 20 hex characters of the SHA-256 hash of the Airflow run ID. Retries replace that stage's files for the same run. Each task gets one retry after 30 seconds. Older runs remain on disk until you remove them.

To cross-check the latest report against the source without Spark, run the following before changing the CSV.

```bash
python src/titanic/check_report.py "$(ls -td titanic-output/*/ | head -1)"
```
