# Airflow 3 Standalone — Setup Instructions

## Folder structure

```
airflow-standalone/
├── Dockerfile            # Builds the Airflow 3 image (incl. SQLite provider)
├── docker-compose.yml    # Orchestrates the standalone container
├── entrypoint.sh         # Seeds sample.db then starts Airflow
├── dags/                 # Drop your DAG files here
├── data/                 # SQLite .db files (mounted at /opt/airflow/data)
│   └── sample.db         # Auto-created on first run (employees + orders tables)
└── INSTRUCTIONS.md       # This file
```

---

## How to run

### 1. Build and start

```bash
docker compose up --build
```

The first run takes a few minutes while Airflow initialises the SQLite database and creates the admin user.

### 2. Open the UI

Navigate to http://localhost:8080

---

## How to get the auto-generated password

Airflow Standalone writes the admin credentials to:

```
$AIRFLOW_HOME/simple_auth_manager_passwords.json.generated
```

Inside the container that path is `/opt/airflow/simple_auth_manager_passwords.json.generated`.

### Option A — print it from a running container

```bash
docker exec airflow-standalone cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

### Option B — read it from the Docker volume on the host

```bash
docker run --rm \
  -v airflow-standalone_airflow-data:/opt/airflow \
  python:3.11-slim \
  cat /opt/airflow/simple_auth_manager_passwords.json.generated
```

> **Note:** the volume name is `<project-directory-name>_airflow-data`.
> If you started compose from a folder called `airflow-standalone`, the volume is
> `airflow-standalone_airflow-data`. Adjust accordingly.

### Option C — watch it in the startup logs

The password is also printed to stdout during `airflow standalone` startup:

```bash
docker compose logs airflow-standalone | grep "Login with username"
```

You will see a line similar to:

```
standalone | Login with username: admin  password: <generated-password>
```

---

## The password file format

`simple_auth_manager_passwords.json.generated` is a JSON file:

```json
{
  "admin": "<bcrypt-hashed-password>"
}
```

The **plain-text** password is only shown in the startup logs (Option C above).
The file stores a bcrypt hash, so you cannot reverse it — use the logs to recover
the password if you missed it, or reset it:

```bash
docker exec airflow-standalone \
  /opt/airflow-env/venv/bin/airflow \
  users reset-password -u admin
```

---

## SQLite connection — add via the Airflow UI

### What gets created automatically

On first container start `entrypoint.sh` creates an **empty** **`/opt/airflow/data/weather.db`**.
No tables are pre-created — you define the schema yourself from your DAGs.

---

### Step-by-step: add the connection in the GUI

**1.** Open http://localhost:8080 and log in.

**2.** In the top navigation bar click **Admin → Connections**.

![Admin menu](https://i.imgur.com/placeholder.png)

**3.** Click the **＋ (Add a new record)** blue button in the top-left of the connections table.

**4.** Fill in the form fields exactly as shown below:

| Field | Value |
|---|---|
| **Connection Id** | `sqlite_weather` |
| **Connection Type** | `SQLite` |
| **Host** | `/opt/airflow/data/weather.db` |
| **Schema** | *(leave empty)* |
| **Login** | *(leave empty)* |
| **Password** | *(leave empty)* |
| **Port** | *(leave empty)* |

> **Connection Type** dropdown — if you don't see `SQLite` in the list it means
> `apache-airflow-providers-sqlite` is not installed. Rebuild the image:
> `docker compose down && docker compose up --build`

**5.** Click **Test** — you should see a green ✅ `Connection successfully tested`.

**6.** Click **Save**.

---

### Verify the connection from a DAG (quick test)

```python
from airflow.decorators import dag, task
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from datetime import datetime

@dag(schedule=None, start_date=datetime(2024, 1, 1), catchup=False)
def sqlite_test():
    query_employees = SQLExecuteQueryOperator(
        task_id="query_employees",
        conn_id="sqlite_weather",         # must match Connection Id above
        sql="SELECT * FROM weather;",
    )

sqlite_test()
```

Save this file to `dags/sqlite_test.py`, wait ~30 s for the DAG processor to pick
it up, then trigger it manually from the UI.

---

### Add a second / custom database

1. Place your own `.db` file inside the `data/` folder on the host:
   ```bash
   cp mydata.db airflow-standalone/data/
   ```
2. In the UI add a new connection with **Host** = `/opt/airflow/data/mydata.db`.
3. No container restart needed — the `data/` folder is a live bind-mount.

---

## Stop and clean up

```bash
# Stop containers (keeps volume data)
docker compose down

# Stop containers AND delete all Airflow data
docker compose down -v
```


docker exec airflow-standalone sqlite3 /opt/airflow/data/weather.db "SELECT * FROM measures LIMIT 10;"