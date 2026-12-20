# Infra: how to run the project services

This folder starts everything the team needs with one command:
Kafka, PostgreSQL, NiFi and Spark. Nobody has to install them by hand.

## What you need

- Docker Desktop (running)
- RAM: the containers use about 2 GB when idle. Spark jobs will use more, so this will be measured again when the jobs run.
- Free ports: `29092`, `5432`, `5433`, `8443`, `4040`, `4041`, `8501`

## Versions

| Tool       | Version | Notes                      |
|------------|---------|----------------------------|
| Kafka      | 3.9.1   | KRaft mode (no ZooKeeper)  |
| PostgreSQL | 16      |                            |
| NiFi       | 2.10.0  |                            |
| Spark      | 3.5.7   | Scala 2.12, Java 17, Python |

## Start, stop, reset

Run all commands inside the `infra/` folder.

| What you want            | Command                    |
|--------------------------|----------------------------|
| Start everything         | `docker compose up -d`     |
| See the status           | `docker compose ps -a`     |
| Stop (data is kept)      | `docker compose down`      |
| Reset from zero          | `docker compose down -v`   |
| Start only some services | `docker compose up -d kafka kafka-init nifi` |

- The first start downloads the images, so it takes a while.
- Wait about 1 to 2 minutes after starting. NiFi is the slowest.
- `kafka-init` creates the topics and then stops. `Exited (0)` is correct.
- **Warning:** `docker compose down -v` deletes all data, including your NiFi flows and PostgreSQL tables. Export your NiFi flow into `nifi/flow/` before you use it.

## Connection addresses

| Service    | From inside containers | From your computer     |
|------------|------------------------|------------------------|
| Kafka      | `kafka:9092`           | `localhost:29092`      |
| PostgreSQL | `postgres:5432`        | `localhost:5432` (fallback `5433`) |
| NiFi       | -                      | https://localhost:8443/nifi |
| Spark UI   | -                      | http://localhost:4040 (Clinic) & http://localhost:4041 (Pharmacy) |
| Dashboard  | -                      | http://localhost:8501 (Streamlit, runs on host) |

- Use `kafka:9092` in NiFi and Spark (they run in containers).
- Use `localhost:29092` in the Python generator (it runs on your computer).

PostgreSQL login: user `admin`, password `admin123`, database `clinic_queue`.

These passwords are for local use only. Do not use them anywhere else.

NiFi login: user `admin`, password `adminadmin123`. The browser shows a certificate warning. Click Advanced, then Proceed. This is normal for a local project.

## Kafka topics

Created automatically on start by `kafka-init` (3 partitions, replication factor 1):

- `clinic-events-raw`
- `pharmacy-events-raw`
- `clinic-events-clean`
- `pharmacy-events-clean`
- `clinic-events-dlq`
- `pharmacy-events-dlq`

List them:

```
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
```

Quick message test (two terminals):

```
docker exec -it kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic clinic-events-raw
docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 --topic clinic-events-raw --from-beginning
```

Type a line in the first terminal. It should appear in the second. Stop both with `Ctrl+C`.

## Folders shared with the containers

| Your folder       | Inside the container            | Used by           |
|-------------------|---------------------------------|-------------------|
| `database/init/`  | `/docker-entrypoint-initdb.d` (PostgreSQL) | SQL files, run **only the first time** the database is created |
| `nifi/flow/`      | `/opt/nifi/nifi-current/flows` (NiFi)      | Exported NiFi Flow Definition JSON |
| `spark/`          | `/opt/spark-app` (Spark)                   | Spark jobs        |

To run the SQL files again, reset with `docker compose down -v`.

## Spark streaming services (`spark-clinic` & `spark-pharmacy`)

Both PySpark Structured Streaming jobs run as dedicated Docker Compose services built from `infra/spark/Dockerfile` (`clinic-queue-spark:3.5.7`), each with `mem_limit: 1024m`, `restart: unless-stopped`, pre-baked Kafka Structured Streaming JARs in `/opt/spark/jars/` (do **not** pass `--packages`), and standard container logging:

```powershell
# Rebuild and start both Spark streaming services
docker compose up -d --build spark-clinic spark-pharmacy

# Inspect live container logs
docker logs -f --tail 50 spark-clinic
docker logs -f --tail 50 spark-pharmacy

# Stop or restart cleanly
docker compose stop spark-clinic spark-pharmacy
```

- **`spark-clinic`**: runs `/opt/spark-app/clinic_job/job.py` (Spark UI `http://localhost:4040`)
- **`spark-pharmacy`**: runs `/opt/spark-app/pharmacy_job/job.py` (Spark UI `http://localhost:4041`)

## Problems

- **"port is already allocated"**: something else uses that port.
  - Docker container: `docker ps --filter "publish=29092"`, then `docker stop NAME`
  - Windows program: `netstat -ano | findstr :29092`, then `tasklist /FI "PID eq NUMBER"`
  - If nothing shows, restart Docker Desktop.
- **A service stopped**: look at its log with `docker logs NAME --tail 60`
- **Computer is slow**: start only what you need, for example `docker compose up -d kafka kafka-init nifi`. Always include `kafka-init`, or the topics will not be created. Check memory with `docker stats --no-stream`.
- **Low RAM on Windows (8 GB)**: create `C:\Users\<your user>\.wslconfig` with:

```
[wsl2]
memory=5GB
```

Then run `wsl --shutdown` and open Docker Desktop again.
