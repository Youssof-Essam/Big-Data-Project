<div align="center">

<img src="docs/assets/banner.svg" alt="Metro Air Compressor Analytics - Big Data Analytics on MetroPT-3" width="100%">

<br>

![Hadoop](https://img.shields.io/badge/Hadoop-3.3.6-89CFF0?style=for-the-badge&labelColor=0B3C5D)
![Spark](https://img.shields.io/badge/Spark-3.5.3-89CFF0?style=for-the-badge&labelColor=0B3C5D)
![Python](https://img.shields.io/badge/Python-3.10-89CFF0?style=for-the-badge&labelColor=0B3C5D)
![Java](https://img.shields.io/badge/Java-11-89CFF0?style=for-the-badge&labelColor=0B3C5D)
![Docker](https://img.shields.io/badge/Docker-Compose-89CFF0?style=for-the-badge&labelColor=0B3C5D)
![Pre-flight](https://img.shields.io/badge/Pre--flight-14%20checks-89CFF0?style=for-the-badge&labelColor=0B3C5D)

**One command builds it. One command starts it. One script proves it works.**

[Overview](#-overview) · [The problem](#-the-problem) · [The dataset](#-the-dataset) · [Five Vs](#-the-five-vs) · [Storage](#-hdfs-storage) · [Architecture](#-architecture) · [How it works](#-how-it-works) · [Quick start](#-quick-start) · [Running jobs](#-running-jobs) · [Configuration](#-configuration) · [Troubleshooting](#-troubleshooting)

</div>

---

## 💠 Overview

This project analyses **sensor readings from the air compressor of a metro train** (the MetroPT-3 dataset) to study how the unit behaves normally and around reported **air leaks**.

This repository is a self-contained **Big Data lab**. It runs a distributed Hadoop and Spark cluster as Docker containers on a single computer, so a team can store data, process it in parallel and analyse it without installing Hadoop, Spark or Java by hand.

It was built for the _Big Data Analytics_ course final project: an end-to-end pipeline with HDFS storage, PySpark processing, a MapReduce vs Spark performance comparison, and advanced analytics.

<img src="docs/assets/capacity.svg" alt="Cluster at a glance" width="100%">

### ✨ What it can do

|     | Functionality           | What you get                                                  |
| :-: | ----------------------- | ------------------------------------------------------------- |
| 🗄️  | **Distributed storage** | HDFS with two DataNodes; every block is stored twice          |
| ⚙️  | **Resource management** | YARN shares CPU and memory between jobs                       |
| 🧩  | **MapReduce in Python** | Hadoop Streaming with your own mapper, combiner and reducer   |
| ⚡  | **Spark, two ways**     | Standalone cluster or Spark on YARN, same code                |
| 🤖  | **Analytics**           | Spark SQL, MLlib and Structured Streaming                     |
| 📓  | **Notebooks**           | JupyterLab already connected to the cluster                   |
| 🔎  | **Observability**       | Web pages for every component, job history and collected logs |
| 🔗  | **No broken links**     | A gateway makes every internal link open from your browser    |
| ✅  | **Self-test**           | A pre-flight script with 14 checks and a saved log            |
| 🔒  | **Local only**          | Published ports listen on `127.0.0.1` by default              |

---

## 🎯 The problem

Metro trains depend on compressed air from the Air Production Unit. An **air leak** can disturb the unit and lead to unplanned maintenance.

> **Problem statement:** How does the behaviour of a metro train's air compressor change around air leaks, and can its sensor readings give an early sign that helps plan maintenance?

**Why it matters:** an early and reliable sign could help the operator repair the unit before service is affected, reduce unplanned maintenance and keep passengers moving.

### Analytical questions

| # | Question | Main technique |
| :-: | --- | --- |
| Q1 | How do pressures, motor current and oil temperature differ between leak periods and normal operation? | Join with the failure table, aggregations |
| Q2 | How much of the time is the compressor off, offloaded or under load, and does this change during leaks? | Feature engineering from `Motor_current` |
| Q3 | How does the compressor's workload change by hour of day, weekday and month? | Time features, grouping |
| Q4 | Do any signals change during the 24 hours before a reported leak? | Time windows |
| Q5 | Which signals differ most between leak and normal readings? | Descriptive statistics, correlation |

---

## 🚇 The dataset

<img src="docs/assets/metro_overview.svg" alt="MetroPT-3 at a glance" width="100%">

### The story

A metro train needs compressed air all day. The **Air Production Unit (APU)**, installed on the roof of the vehicle, supplies it to several systems. One of them is the secondary suspension, which keeps the train level however many passengers are on board.

The unit works in a cycle: the compressor fills the reservoirs, rests while there is enough pressure, and starts again when pressure falls. An **air leak** disturbs that cycle. If the signs of trouble can be seen in the sensor data, maintenance can be planned before the train is affected. This is called **predictive maintenance**.

<img src="docs/assets/apu.svg" alt="How the Air Production Unit works and where each signal comes from" width="100%">

<img src="docs/assets/motor_states.svg" alt="Motor current level for each compressor state" width="80%">

### Columns

The file is one long table. Each row is a snapshot of all the sensors at one moment. Besides the 15 signals there are two identification columns:

| Column | Meaning | Example |
| --- | --- | --- |
| _(no name)_ | Row number written when the file was saved: 0, 10, 20, ... Not a sensor, so not a model feature | `20` |
| `timestamp` | Date and time of the reading | `2020-02-01 00:00:19` |

<img src="docs/assets/columns_analog.svg" alt="Analogue signals: meaning, unit and a sample value" width="100%">

<img src="docs/assets/columns_digital.svg" alt="Digital signals: meaning and a sample value" width="100%">

<details>
<summary><b>Each signal in plain words</b></summary>

<br>

| Column | Think of it as |
| --- | --- |
| `TP2` | How hard the compressor itself is pushing. Near zero in the idle sample rows |
| `TP3` | The pressure that reaches the panel which hands air to the train |
| `H1` | A pressure reading tied to the filter that separates droplets from the air |
| `DV_pressure` | What happens when the dryer towers blow out their moisture |
| `Reservoirs` | How full the air tanks are |
| `Oil_temperature` | How warm the compressor is running |
| `Motor_current` | How hard the motor is working |
| `COMP` | "Am I resting?" 1 means no air is being taken in |
| `DV_eletric` | "Am I delivering?" 1 means compressed air is going out under load |
| `Towers` | Whose turn it is: the two dryer towers alternate |
| `MPG` | The "start compressing" control, triggered by falling pressure |
| `LPS` | The low pressure warning |
| `Pressure_switch` | A switch watching the discharge of the dryer towers |
| `Oil_level` | The oil level indicator |
| `Caudal_impulses` | A counter of pulses for the air sent to the reservoirs |

The names `DV_eletric` and `Caudal_impulses` are spelled exactly like this in the file.

</details>

### A closer look at real rows

<img src="docs/assets/readings.svg" alt="Five real readings from the first minutes of the file" width="100%">

What these rows say:

- **The compressor is idle:** motor current is almost zero, `COMP = 1` and `DV_eletric = 0`.
- **The tanks are well filled:** pressure is above 9 bar, so `LPS` stays 0.
- **Pressure falls slowly:** `TP3` goes from 9.358 to 9.152 bar in about three minutes.
- **The oil cools a little:** from 53.6 to 53.15 °C.
- **Tiny negative pressures** such as -0.012 are effectively zero.

### Reported failures

<img src="docs/assets/failures.svg" alt="Timeline and duration of the four reported air leaks" width="100%">

| # | Start | End | Failure |
| :-: | --- | --- | --- |
| 1 | 2020-04-18 00:00 | 2020-04-18 23:59 | Air leak |
| 2 | 2020-05-29 23:30 | 2020-05-30 06:00 | Air leak |
| 3 | 2020-06-05 10:00 | 2020-06-07 14:30 | Air leak |
| 4 | 2020-07-15 14:30 | 2020-07-15 19:00 | Air leak |

The data is **unlabelled**. To compare leak periods with normal ones, each row has to be matched against this table by its `timestamp`.

### Things to watch in the documentation

| Topic | What we found |
| --- | --- |
| Sampling rate | The sources mention both 1 Hz and 0.1 Hz. The rows we inspected are about 10 seconds apart |
| Number of records | The PDF says 15,169,480 while the UCI page says 1,516,948. Count the rows in your copy |
| `Oil_level` | Documented as active when oil is low, yet it is 1 in ordinary rows. Treat its meaning with care |
| Failure report | The published table repeats the number #1, and one maintenance note has a date before its failure |

### Source

[UCI Machine Learning Repository: MetroPT-3](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset), licensed CC BY 4.0.

> Davari, N., Veloso, B., Ribeiro, R., & Gama, J. (2021). _MetroPT-3 Dataset_. UCI Machine Learning Repository. https://doi.org/10.24432/C5VW3R

The APU description follows Veloso et al. (2022), [_The MetroPT dataset for predictive maintenance_](https://pmc.ncbi.nlm.nih.gov/articles/PMC9747912).

The CSV (about 209 MB) is not committed to Git. Download it and place it in `data/raw/`.

---

## 🖐 The Five Vs

| V | In this dataset | What it means for the project |
| --- | --- | --- |
| **Volume** | About 1.5 million readings, about 209 MB, above the recommended 500,000 records or 200 MB | Stored in HDFS and processed in parallel |
| **Velocity** | Sensors report continuously; the file holds about one reading every 10 seconds | Suits replaying the data as a stream |
| **Variety** | Timestamps, 7 continuous sensor values, 8 on/off signals and a separate failure report table. All of it is structured, so variety is the weakest V here | Different types need different cleaning, and the two tables need a join |
| **Veracity** | No label column, documentation that contradicts itself, small negative pressures | Values and timestamps must be checked before drawing conclusions |
| **Value** | Signs of air leaks can support maintenance planning | The reason for the analysis |

---

## 🗄 HDFS storage

<img src="docs/assets/hdfs_layout.svg" alt="HDFS folder structure and block replication" width="100%">

| HDFS path | Content |
| --- | --- |
| `/project/raw/metropt3.csv` | The original dataset, never modified |
| `/project/reference/failures.csv` | The four reported failure periods (copy of `data/failures.csv`) |
| `/project/processed/` | Cleaned data, written in Phase 2 |
| `/project/output/` | Results of jobs |

Load everything with one command. It also saves a terminal log in `logs/`:

```bash
docker compose exec client bash scripts/phase1_hdfs.sh
```

---

## 🏗 Architecture

<img src="docs/assets/architecture.svg" alt="System architecture" width="100%">

Every Hadoop and Spark service starts from **the same image** (`bda-cluster:latest`). What makes a container a NameNode or a worker is the _role_ passed to `docker/entrypoint.sh`.

| Service           | Layer   | Role                                      | Web page                         |
| ----------------- | ------- | ----------------------------------------- | -------------------------------- |
| `namenode`        | Storage | Keeps the file system's metadata          | [:9870](http://localhost:9870)   |
| `datanode1`       | Storage | Stores data blocks                        | [:9864](http://localhost:9864)   |
| `datanode2`       | Storage | Stores data blocks                        | [:9865](http://localhost:9865)   |
| `hdfs-init`       | Setup   | Creates required HDFS folders, then exits | none                             |
| `resourcemanager` | YARN    | Accepts and schedules applications        | [:8088](http://localhost:8088)   |
| `nodemanager1`    | YARN    | Runs containers on request                | [:8042](http://localhost:8042)   |
| `nodemanager2`    | YARN    | Runs containers on request                | [:8043](http://localhost:8043)   |
| `historyserver`   | YARN    | Serves finished MapReduce jobs and logs   | [:19888](http://localhost:19888) |
| `spark-master`    | Spark   | Coordinates the standalone cluster        | [:8080](http://localhost:8080)   |
| `spark-worker-1`  | Spark   | Runs executors                            | [:8081](http://localhost:8081)   |
| `spark-worker-2`  | Spark   | Runs executors                            | [:8082](http://localhost:8082)   |
| `spark-history`   | Spark   | Shows finished Spark applications         | [:18080](http://localhost:18080) |
| `client`          | Access  | JupyterLab and job submission             | [:8888](http://localhost:8888)   |
| `gateway`         | Access  | nginx; forwards and rewrites web pages    | all of the above except Jupyter  |

---

## 🔬 How it works

### 1. Boot sequence

<img src="docs/assets/startup.svg" alt="Boot sequence" width="100%">

Services declare **health checks**, and dependants wait for them. `hdfs-init` waits for HDFS to leave safe mode and for enough DataNodes to register, then creates:

| HDFS folder     | Used for                                           |
| --------------- | -------------------------------------------------- |
| `/spark-events` | Spark event logs, read by the Spark History Server |
| `/tmp/logs`     | Aggregated YARN logs                               |
| `/user/root`    | Home folder for jobs                               |

### 2. Storage with HDFS

<img src="docs/assets/hdfs.svg" alt="How HDFS stores a file" width="100%">

The **NameNode** remembers which blocks make up each file and where they are. The **DataNodes** hold the blocks. Data lives in Docker volumes, so it survives restarts.

The folders used by this project are listed under [HDFS storage](#-hdfs-storage).

### 3. MapReduce on YARN

<img src="docs/assets/mapreduce.svg" alt="Hadoop Streaming word count" width="100%">

1. The client submits the job to the **ResourceManager**.
2. YARN starts an **Application Master** in a container on a NodeManager.
3. The Application Master asks for map and reduce containers.
4. Each container runs your Python script, reading from standard input and writing to standard output.
5. Results are written to HDFS; logs are collected and the History Server records the job.

### 4. Spark

<img src="docs/assets/spark.svg" alt="Spark standalone and Spark on YARN" width="100%">

The **driver** runs in the `client` container (your script or notebook). Executors run on Spark workers or on YARN NodeManagers. Kryo serialization and event logging are enabled in `spark-defaults.conf`.

### 5. The web gateway and logs

<img src="docs/assets/gateway.svg" alt="Why every link opens" width="100%">

---

## 🚀 Quick start

### Requirements

| Need                                             | Recommended                                |
| ------------------------------------------------ | ------------------------------------------ |
| Docker Desktop, or Docker Engine with Compose v2 | recent version                             |
| Memory available to Docker                       | about 8 GB                                 |
| Free disk space                                  | about 10 GB                                |
| Internet                                         | needed for the first build and first start |

### Start

```bash
git clone <this-repository>
cd Big-Data-Project

docker compose build                        # first time: roughly 20-30 minutes
docker compose up -d --remove-orphans       # returns when services are healthy
docker compose ps -a                        # hdfs-init "Exited (0)" is expected
docker compose exec client bash scripts/preflight.sh
```

The build downloads Hadoop and Spark from the Apache archive and **verifies their SHA-512 checksums** before unpacking.

### Daily use

| Task                         | Command                                  |
| ---------------------------- | ---------------------------------------- |
| Pause the cluster            | `docker compose stop`                    |
| Start it again               | `docker compose up -d`                   |
| Open a shell in the cluster  | `docker compose exec client bash`        |
| Follow one service's log     | `docker compose logs -f resourcemanager` |
| Remove containers, keep data | `docker compose down`                    |

> [!WARNING]
> `docker compose down -v` deletes the volumes, and with them **everything stored in HDFS**.

---

## 🧪 Running jobs

All commands below run inside `docker compose exec client bash`, from `/workspace`.

### Load data into HDFS

Place the dataset in `data/raw/`, then:

```bash
bash scripts/phase1_hdfs.sh
```

### Hadoop Streaming

```bash
mapred streaming \
  -files src/mapreduce/mapper.py,src/mapreduce/reducer.py \
  -mapper  "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -input  /project/raw/metropt3.csv \
  -output /project/output/mapreduce 2>&1 | tee logs/mapreduce.log
```

The output folder must not exist yet. Add `-combiner "python3 reducer.py"` only when the reducer's operation can safely be applied twice.

### PySpark

```bash
spark-submit src/spark/<script>.py 2>&1 | tee logs/spark.log     # standalone
spark-submit --master yarn src/spark/<script>.py                 # on YARN
```

### From a notebook

Open [JupyterLab](http://localhost:8888) (token `bda` by default):

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("exploration")
         .config("spark.cores.max", 2)      # leave cores for other apps
         .getOrCreate())

df = spark.read.csv("hdfs:///project/raw/metropt3.csv", header=True, inferSchema=True)
df.printSchema()

spark.stop()
```

### Fair benchmarking

- Use the **same input and the same task** for pandas, MapReduce, RDDs and DataFrames.
- YARN and Spark standalone each offer 4 cores and 4 GB in total, but they hand them out differently. Record the settings of every run, or fix them, for example `--master yarn --num-executors 2 --executor-cores 1 --executor-memory 1g`.
- Run one job at a time and repeat each measurement several times.
- Try several input sizes to study scalability.

---

## 🛠 Configuration

### `.env`

| Variable                           | Default     | Meaning                                                         |
| ---------------------------------- | ----------- | --------------------------------------------------------------- |
| `HOST_BIND`                        | `127.0.0.1` | Network address the ports listen on                             |
| `*_PORT`                           | see file    | Change one if it is already taken (keep the two DataNode ports) |
| `JUPYTER_TOKEN`                    | `bda`       | JupyterLab password                                             |
| `HDFS_REPLICATION`                 | `2`         | Copies of each block                                            |
| `YARN_NM_MEMORY_MB`                | `2048`      | Memory each NodeManager offers                                  |
| `YARN_NM_VCORES`                   | `2`         | Virtual cores each NodeManager offers                           |
| `YARN_MAX_ALLOC_MB`                | `2048`      | Largest single YARN container                                   |
| `MR_CONTAINER_MB`                  | `1024`      | Size of MapReduce containers                                    |
| `SPARK_WORKER_CORES`               | `2`         | Cores per Spark worker                                          |
| `SPARK_WORKER_MEMORY`              | `2g`        | Memory per Spark worker                                         |
| `NM_MEM_LIMIT`, `WORKER_MEM_LIMIT` | `3g`        | Docker memory ceiling per container                             |

On a smaller machine try `YARN_NM_MEMORY_MB=1536` and `SPARK_WORKER_MEMORY=1g`.

### Applying changes

| You edited                                                      | Then run                                           |
| --------------------------------------------------------------- | -------------------------------------------------- |
| `.env`, `docker/config/*`, gateway template                     | `docker compose up -d --force-recreate`            |
| `docker/Dockerfile`, `docker/entrypoint.sh`, `requirements.txt` | `docker compose build` then `docker compose up -d` |

### Python libraries

| Library      | Version |
| ------------ | ------- |
| numpy        | 1.26.4  |
| pandas       | 2.2.3   |
| pyarrow      | 17.0.0  |
| matplotlib   | 3.9.2   |
| seaborn      | 0.13.2  |
| scikit-learn | 1.5.2   |
| py4j         | 0.10.9.7 |
| jupyter      | 1.1.1   |

PySpark comes with the Spark 3.5.3 installation.

---

## 📁 Project structure

```
Big-Data-Project/
├── compose.yaml                 the whole cluster definition
├── .env                         ports and resource sizes
├── requirements.txt             pinned Python libraries
├── docker/
│   ├── Dockerfile               the shared image
│   ├── entrypoint.sh            turns a container into its role
│   ├── config/                  Hadoop, YARN, MapReduce and Spark settings
│   └── gateway/                 nginx rewrite rules
├── scripts/
│   ├── preflight.sh             end-to-end self-test
│   └── phase1_hdfs.sh           loads the data into HDFS
├── src/
│   ├── mapreduce/               mapper.py, reducer.py
│   ├── spark/                   clean_eda.py, benchmark.py, advanced_analytics.py
│   └── utils/                   timers.py
├── notebooks/                   Jupyter notebooks
├── data/                        failures.csv; raw/ holds the dataset (not in Git)
├── logs/                        execution and pre-flight logs
└── docs/assets/                 diagrams used in this README
```

---

## ✅ Pre-flight check

```bash
docker compose exec client bash scripts/preflight.sh
```

| Area          | Checks                                                                               |
| ------------- | ------------------------------------------------------------------------------------ |
| **HDFS**      | two DataNodes alive · required folders exist · write and read a file                 |
| **YARN**      | two NodeManagers running · MapReduce job in Python · logs collected · job in history |
| **Spark**     | two workers · job on standalone · event log saved · job on YARN                      |
| **Libraries** | pandas, MLlib and Structured Streaming                                               |
| **Web**       | every page and Jupyter answer · the application **logs** link opens                  |

A healthy cluster ends with:

```
=== PASS: 14   FAIL: 0 ===
```

Each run is saved to `logs/preflight-<date>-<time>.log`.

---

## 🗺 Project workflow

<img src="docs/assets/pipeline.svg" alt="Project pipeline" width="100%">

---

## 🩺 Troubleshooting

| Symptom                                      | Likely cause                                 | What to do                                                           |
| -------------------------------------------- | -------------------------------------------- | -------------------------------------------------------------------- |
| `port is already allocated`                  | Another program uses the port                | Change it in `.env`, run `up -d` again                               |
| A YARN job stays `ACCEPTED`                  | Another application holds the resources      | Wait, or `yarn application -list` then `yarn application -kill <id>` |
| `Initial job has not accepted any resources` | A notebook still holds all Spark cores       | Run `spark.stop()` in that notebook                                  |
| `Output directory already exists`            | MapReduce never overwrites                   | `hdfs dfs -rm -r <folder>` after checking it                         |
| Port 4040 shows an error                     | No Spark application is running              | Open it while a job runs, or use port 18080                          |
| Old applications missing on port 8088        | The list resets when YARN restarts           | Use ports 19888 or 18080 for history                                 |
| `\r: command not found`                      | A script was saved with Windows line endings | Save it with **LF** endings                                          |
| A service is `unhealthy`                     | It failed to start                           | `docker compose logs --tail 50 <service>`                            |

---

## ➕ Scaling out

1. Copy a `datanodeN` or `nodemanagerN` block in `compose.yaml` and rename it.
2. For a DataNode, also add its volume under `volumes:`.
3. To open the new node's web page, add it to `docker/gateway/default.conf.template` and to the gateway's ports.

More nodes on the same laptop show how the system scales out, but they share the same hardware, so do not expect a proportional speed-up.

---

## 🔐 Security and limitations

- This is a **learning environment**, not a production deployment.
- Hadoop and Spark pages have no login, and HDFS is browsed as `root`. Keep `HOST_BIND=127.0.0.1`.
- Change `JUPYTER_TOKEN` before opening the cluster to any network.
- There is a single NameNode and a single ResourceManager, so no high availability.
- All nodes share one machine; performance results describe this setup only.

<div align="center">

<br>

**Big Data Analytics · Final Project**

💙

</div>
