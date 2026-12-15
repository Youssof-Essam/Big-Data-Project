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

[Overview](#-overview) · [The problem](#-the-problem) · [The dataset](#-the-dataset) · [Five Vs](#-the-five-vs) · [Storage](#-hdfs-storage) · [Results](#-results-at-a-glance) · [Phase 2](#-phase-2-cleaning-features-and-exploration) · [Phase 3](#-phase-3-distributed-processing-and-performance) · [Phase 4](#-phase-4-real-time-analytics-with-structured-streaming) · [Insights](#-insights) · [Architecture](#-architecture) · [How it works](#-how-it-works) · [Quick start](#-quick-start) · [Running jobs](#-running-jobs) · [Configuration](#-configuration) · [Troubleshooting](#-troubleshooting)

</div>

---

## 💠 Overview

This project analyses **sensor readings from the air compressor of a metro train** (the MetroPT-3 dataset) to study how the unit behaves normally and around reported **air leaks**. It covers the whole path: storage in HDFS, cleaning and exploration with PySpark, a performance comparison of four engines, and a real-time alert built with Structured Streaming.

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

|  #  | Question                                                                                                | Main technique                                             |
| :-: | ------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------- |
| Q1  | How do pressures, motor current and oil temperature differ between leak periods and normal operation?   | Join with the failure table, aggregations                  |
| Q2  | How much of the time is the compressor off, offloaded or under load, and does this change during leaks? | Feature engineering from `Motor_current` and `DV_electric` |
| Q3  | How does the compressor's workload change by hour of day, weekday and month?                            | Time features, grouping                                    |
| Q4  | Do any signals change during the 24 hours before a reported leak?                                       | Time windows                                               |
| Q5  | Which signals differ most between leak and normal readings?                                             | Descriptive statistics, correlation                        |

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

| Column      | Meaning                                                                                         | Example               |
| ----------- | ----------------------------------------------------------------------------------------------- | --------------------- |
| _(no name)_ | Row number written when the file was saved: 0, 10, 20, ... Not a sensor, so not a model feature | `20`                  |
| `timestamp` | Date and time of the reading                                                                    | `2020-02-01 00:00:19` |

<img src="docs/assets/columns_analog.svg" alt="Analogue signals: meaning, unit and a sample value" width="100%">

<img src="docs/assets/columns_digital.svg" alt="Digital signals: meaning and a sample value" width="100%">

<details>
<summary><b>Each signal in plain words</b></summary>

<br>

| Column            | Think of it as                                                               |
| ----------------- | ---------------------------------------------------------------------------- |
| `TP2`             | How hard the compressor itself is pushing. Near zero in the idle sample rows |
| `TP3`             | The pressure that reaches the panel which hands air to the train             |
| `H1`              | A pressure reading tied to the filter that separates droplets from the air   |
| `DV_pressure`     | What happens when the dryer towers blow out their moisture                   |
| `Reservoirs`      | How full the air tanks are                                                   |
| `Oil_temperature` | How warm the compressor is running                                           |
| `Motor_current`   | How hard the motor is working                                                |
| `COMP`            | "Am I resting?" 1 means no air is being taken in                             |
| `DV_eletric`      | "Am I delivering?" 1 means compressed air is going out under load            |
| `Towers`          | Whose turn it is: the two dryer towers alternate                             |
| `MPG`             | The "start compressing" control, triggered by falling pressure               |
| `LPS`             | The low pressure warning                                                     |
| `Pressure_switch` | A switch watching the discharge of the dryer towers                          |
| `Oil_level`       | The oil level indicator                                                      |
| `Caudal_impulses` | A counter of pulses for the air sent to the reservoirs                       |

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

|  #  | Start            | End              | Failure  |
| :-: | ---------------- | ---------------- | -------- |
|  1  | 2020-04-18 00:00 | 2020-04-18 23:59 | Air leak |
|  2  | 2020-05-29 23:30 | 2020-05-30 06:00 | Air leak |
|  3  | 2020-06-05 10:00 | 2020-06-07 14:30 | Air leak |
|  4  | 2020-07-15 14:30 | 2020-07-15 19:00 | Air leak |

The data is **unlabelled**. To compare leak periods with normal ones, each row has to be matched against this table by its `timestamp`.

### Things to watch in the documentation

| Topic             | What we found                                                                                                                                                     |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Sampling rate     | The sources mention both 1 Hz and 0.1 Hz. The rows we inspected are about 10 seconds apart                                                                        |
| Number of records | The PDF says 15,169,480 while the UCI page says 1,516,948. Count the rows in your copy                                                                            |
| `Oil_level`       | Documented as active when oil is low, yet it is 1 in ordinary rows. Treat its meaning with care                                                                   |
| Failure report    | The published table repeats the number #1, and one maintenance note has a date before its failure                                                                 |
| Time range        | The description says February to August, but the file runs to **1 Sep 2020 03:59:50** (530 readings in September). They are kept and the real range is documented |

### Source

[UCI Machine Learning Repository: MetroPT-3](https://archive.ics.uci.edu/dataset/791/metropt+3+dataset), licensed CC BY 4.0.

> Davari, N., Veloso, B., Ribeiro, R., & Gama, J. (2021). _MetroPT-3 Dataset_. UCI Machine Learning Repository. https://doi.org/10.24432/C5VW3R

The APU description follows Veloso et al. (2022), [_The MetroPT dataset for predictive maintenance_](https://pmc.ncbi.nlm.nih.gov/articles/PMC9747912).

The CSV (about 209 MB, 208.2 MiB in HDFS) is not committed to Git. Download it and place it in `data/raw/`.

---

## 🖐 The Five Vs

| V            | In this dataset                                                                                                                                         | What it means for the project                                           |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| **Volume**   | About 1.5 million readings, about 209 MB, above the recommended 500,000 records or 200 MB                                                               | Stored in HDFS and processed in parallel                                |
| **Velocity** | Sensors report continuously; the file holds about one reading every 10 seconds                                                                          | Suits replaying the data as a stream                                    |
| **Variety**  | Timestamps, 7 continuous sensor values, 8 on/off signals and a separate failure report table. All of it is structured, so variety is the weakest V here | Different types need different cleaning, and the two tables need a join |
| **Veracity** | No label column, documentation that contradicts itself, small negative pressures                                                                        | Values and timestamps must be checked before drawing conclusions        |
| **Value**    | Signs of air leaks can support maintenance planning                                                                                                     | The reason for the analysis                                             |

---

## 🗄 HDFS storage

<img src="docs/assets/hdfs_layout.svg" alt="HDFS folder structure and block replication" width="100%">

| HDFS path                         | Content                                                         |
| --------------------------------- | --------------------------------------------------------------- |
| `/project/raw/metropt3.csv`       | The original dataset, never modified                            |
| `/project/reference/failures.csv` | The four reported failure periods (copy of `data/failures.csv`) |
| `/project/processed/`             | Cleaned data, written in Phase 2                                |
| `/project/output/`                | Results of jobs                                                 |

<details>
<summary><b>Evidence from the NameNode web page</b></summary>

<br>

The 208.19 MB file is split into two blocks (134,217,728 bytes and 84,082,779 bytes), each stored on both DataNodes.

<p align="center">
<img src="docs/HDFS/HDFS.jpeg" alt="NameNode overview" width="80%">
</p>
<p align="center">
<img src="docs/HDFS/HDFS%20project.png" alt="/project folders" width="49%">
<img src="docs/HDFS/HDFS%20Files.png" alt="/project/raw" width="49%">
</p>
<p align="center">
<img src="docs/HDFS/HDFS%20Block%200.jpeg" alt="Block 0 of metropt3.csv" width="32%">
<img src="docs/HDFS/HDFS%20Block%201.jpeg" alt="Block 1 of metropt3.csv" width="32%">
<img src="docs/HDFS/HDFS%20Failuers%20Table.jpeg" alt="failures.csv" width="32%">
</p>
<p align="center">
<img src="docs/HDFS/HDFS%20Failuers%20Table%20Block%200.jpeg" alt="Block 0 of failures.csv" width="49%">
<img src="docs/HDFS/HDFS%20processed%20dataset.png" alt="/project/processed" width="49%">
</p>

</details>

Load everything with one command. It also saves a terminal log in `logs/`:

```bash
docker compose exec client bash scripts/phase1_hdfs.sh
```

---

## 📊 Results at a glance

<img src="docs/figures/readme_kpis.png" alt="Key numbers of the project" width="100%">

```mermaid
flowchart LR
    A["<b>Phase 1</b><br/>Problem, dataset<br/>HDFS storage"] --> B["<b>Phase 2</b><br/>Cleaning, features<br/>Spark SQL, EDA"]
    B --> C["<b>Phase 3</b><br/>Pandas, MapReduce<br/>RDD, DataFrame"]
    C --> D["<b>Phase 4</b><br/>Structured Streaming<br/>window alerts"]
    D --> E["<b>Insights</b><br/>recommendations"]
    classDef p fill:#E3F4FD,stroke:#4FA8D8,color:#0B3C5D;
    classDef k fill:#0B3C5D,stroke:#0B3C5D,color:#ffffff;
    class A,B,C,D p;
    class E k;
```

| Phase | What was done                                                                                        | Where                                                                             |
| :---: | ---------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------- |
| **1** | Problem, five analytical questions, MetroPT-3 profile, Five Vs, storage in HDFS                      | this README · `scripts/phase1_hdfs.sh`                                            |
| **2** | PySpark cleaning, feature engineering, state-aware outlier flags, Spark SQL analysis, charts         | `src/spark/clean_eda.py` · notebooks `02`, `03`, `04`                             |
| **3** | One task, four engines (Pandas, Hadoop Streaming, PySpark RDD, PySpark DataFrame), three input sizes | `src/mapreduce/` · `src/spark/benchmark.py` · `phase3_performance_analysis.ipynb` |
| **4** | Structured Streaming: simulated ingestion, 30 minute sliding windows, alert rule, latency            | `src/spark/advanced_analytics.py` · notebook `05`                                 |

---

## 🧹 Phase 2: cleaning, features and exploration

All of this runs in **PySpark DataFrames and Spark SQL** on the cluster. The cleaning job (`src/spark/clean_eda.py`) writes one Parquet dataset to HDFS (`/project/processed/metropt3_clean`, partitioned by month, 27 columns). The notebooks only read it.

### Data quality: what was checked and what was found

| Check                                                                            |              Rows | Decision                                                                                            |
| -------------------------------------------------------------------------------- | ----------------: | --------------------------------------------------------------------------------------------------- |
| Rows read from HDFS                                                              |         1,516,948 | start                                                                                               |
| Unparsable lines                                                                 |                 0 | removed (none found)                                                                                |
| Missing values                                                                   |                 0 | rows would be removed (none found)                                                                  |
| Exact duplicate rows                                                             |                 0 | removed (none found)                                                                                |
| Timestamps with several different records                                        |                 0 | would be kept and reported                                                                          |
| Physically impossible values (outside sensor limits, non-binary digital signals) |                 0 | rows would be removed (none found)                                                                  |
| Floating point noise such as `-0.0120000000000004`                               |         1,516,839 | rounded to 4 decimals                                                                               |
| Small negative pressures (between -0.5 and 0 bar)                                | 1,512,619 (99.7%) | **kept as measured**: nothing shows they are errors, and clipping them to 0 would change the signal |
| Misspelled column `DV_eletric`                                                   |          1 column | renamed to `DV_electric`                                                                            |
| **Rows kept**                                                                    |     **1,516,948** | 100%                                                                                                |

> **Observed period:** 1 Feb 2020 00:00:00 to 1 Sep 2020 03:59:50. The 530 readings of September are kept and documented; the period was not cut to the months named in the project description.

#### Hidden missing data: gaps in time

The columns are complete, but whole stretches of time are absent. The usual step between readings is **10 s**; there are **331 gaps longer than 60 s**, adding up to **37.9 days of a 213 day period (17.8%)**. Gaps are never filled with invented values.

<img src="docs/figures/readme_gaps.png" alt="Largest gaps in the data" width="75%">

#### Contradictions between signals

Rows that contradict the documentation are **reported and kept**: a contradiction can be a documentation problem or a real symptom.

<img src="docs/figures/readme_inconsistencies.png" alt="Contradictions between signals" width="85%">

- `Oil_level = 1` in **90.4%** of rows although it is documented as the _low oil_ alarm. A "low oil" alarm that is on most of the time is not a usable alarm, and in August it falls to about 45% of the time. We treat it as a signal of unclear meaning.
- `COMP` and `MPG` are documented as identical but differ in 0.43% of rows.
- `TP3` and `Reservoirs` never differ by more than 0.5 bar (correlation 1.000), so they carry the same information.

### Feature engineering

| Feature                                    | How it is built                                                                                                                                |
| ------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| `state`                                    | `off` when `Motor_current` is below 2 A; `under_load` when `DV_electric = 1`; `starting` for 8 A and above without load; otherwise `offloaded` |
| `is_loaded`                                | 1 when `DV_electric = 1`                                                                                                                       |
| `hour`, `weekday`, `month`, `date`         | from `timestamp`                                                                                                                               |
| `tp3_res_diff`                             | `TP3 - Reservoirs`                                                                                                                             |
| `<sensor>_state_iqr_outlier`, `n_outliers` | IQR flag **computed inside each compressor state**, per analogue sensor                                                                        |
| `period`, `failure_id`                     | broadcast **range join** with the failure table: `normal`, `pre_leak_24h` (24 hours before a leak) or `leak`                                   |

> **Why the load is read from `DV_electric` and not from a current threshold.** During leaks the motor current hovers around 5.5 A, so a fixed threshold labelled many loaded readings as "offloaded". The documented load signal does not have that problem.

> **Why outliers are flagged per state.** `TP2` is near zero when the compressor is off and high under load. One IQR fence for the whole dataset flags healthy loaded readings as outliers (about 18% of `TP2` and 16% of `H1`). Fences are therefore calculated separately for every state. Readings are **never deleted or overwritten**; the flags only mark unusual values.

### The five analytical questions, answered with Spark SQL

<img src="docs/figures/readme_leak_vs_normal.png" alt="Leak periods against normal operation" width="100%">

**Q1. How do pressures, current and oil temperature differ between leak and normal periods?**

|                                     | Normal (1,458,326 readings) | Leak (29,954 readings) |
| ----------------------------------- | --------------------------: | ---------------------: |
| Time under load (`DV_electric = 1`) |                       14.3% |              **99.5%** |
| Time with the compressor off        |                       55.8% |               **0.3%** |
| Motor current (A)                   |                        1.98 |               **5.53** |
| Oil temperature (°C)                |                        62.4 |               **75.6** |
| `TP3` (bar)                         |                        9.00 |               **8.29** |
| `TP2` (bar)                         |                        1.23 |               **8.12** |
| `DV_pressure` (bar)                 |                       0.020 |              **1.860** |

An explicit SQL `LEFT JOIN` between the readings and the failure table gives the same picture for every reported failure:

| Failure | Start            | End              | Readings | `TP3` (bar) | Current (A) | Oil (°C) |
| :-----: | ---------------- | ---------------- | -------: | ----------: | ----------: | -------: |
|    1    | 2020-04-18 00:00 | 2020-04-18 23:59 |    8,657 |        8.81 |        5.60 |     74.1 |
|    2    | 2020-05-29 23:30 | 2020-05-30 06:00 |    2,360 |        8.40 |        5.57 |     75.9 |
|    3    | 2020-06-05 10:00 | 2020-06-07 14:30 |   17,315 |        8.02 |        5.49 |     75.5 |
|    4    | 2020-07-15 14:30 | 2020-07-15 19:00 |    1,622 |        8.21 |        5.51 |     83.9 |

**Q2. How is time split between compressor states, and does it change during leaks?** In normal operation the compressor is **off more than half of the time** (55.8%). During a leak it almost never stops (0.3%): it works under load nearly all the time.

<img src="docs/figures/readme_states.png" alt="Compressor state by period" width="85%">

<sub>Offloaded means the motor runs but the compressor delivers no air; the last share also contains the very rare starting readings.</sub>

**Q3. How does the workload change with hour, weekday and month?** The hour of the day and the weekday show only small differences. The month matters more: the share of time under load rises from 6.1% in February to **26.0% in June**, then falls back to 15.8% in July and 12.7% in August. Several of the busiest days are leak days, but not all of them.

<img src="docs/figures/readme_monthly_load.png" alt="Time under load by month" width="85%">

<sub>\*September has only 530 readings.</sub>

**Q4. Does anything change in the 24 hours before a leak?** Averaged over the whole day before a leak, the signals stay close to normal and the four leaks do not agree with each other. The change shows up **in the last minutes before the reported start**. In the one-minute resolution plots of leaks #2 and #3 the compressor stops switching off and starts working continuously roughly 10 to 20 minutes **before** the time written in the failure report. This is the pattern the streaming job in Phase 4 looks for.

<img src="docs/figures/zoom_normal.png" alt="A normal hour" width="100%">
<img src="docs/figures/zoom_leak2.png" alt="Leak 2, one hour before to two hours after the reported start" width="100%">

_Top: a normal hour. The compressor works for a few minutes, then rests while `TP2` and `H1` mirror each other. Bottom: leak #2. After the dotted line (reported start) the cycles disappear: the current stays near 5.6 A and the oil keeps heating._

**Q5. Which signals differ most between leak and normal readings?**

<img src="docs/figures/readme_signal_shift.png" alt="Signals ranked by difference between leak and normal" width="80%">

`DV_pressure` is by far the strongest (6.6 standard deviations higher during leaks), followed by `DV_electric`, `H1`, `COMP`, `MPG`, `TP2` and the oil temperature. These are the first signals to monitor. The table shows association, not cause.

### More findings from the exploration

- **`TP2` and `TP3` look unrelated overall (r ≈ 0) but are strongly related inside each state:** about **-0.6 while offloaded** and about **+0.8 under load**. Pearson correlation only measures straight lines and the relationship changes with what the compressor is doing.
- **Distributions:** only `Oil_temperature`, `Reservoirs` and `TP3` look roughly normal. `TP2`, `H1`, `DV_pressure` and `Motor_current` are bimodal or spiky, because they switch between operating modes. Each sensor was compared with normal, lognormal, uniform and exponential shapes (distance D and Q-Q plots in notebook `03`).
- **Drying cycle:** `DV_pressure` is high (2.65 bar on average) only when `Towers = 1` and `Pressure_switch = 0`, the moment the dryer tower blows out its moisture (notebook `04`).

<p align="center">
<img src="docs/figures/q8_dist_Oil_temperature.png" alt="Distribution of Oil_temperature" width="49%">
<img src="docs/figures/q8_dist_Motor_current.png" alt="Distribution of Motor_current" width="49%">
</p>

<details>
<summary><b>Spark UI evidence for Phase 2</b></summary>

<br>

The notebooks ran as Spark applications on the standalone cluster and are listed in the Spark History Server with their jobs and SQL queries.

<img src="docs/Spark/Spark%20History%20Server.png" alt="Spark History Server" width="100%">
<img src="docs/Spark/Spark%20Jobs%20Notebook%20Deep%20Dive.png" alt="Spark jobs of a notebook" width="100%">
<img src="docs/Spark/Spark%20jobs%20Notebook%20Deep%20Dive_.png" alt="Spark jobs of a notebook, stages" width="100%">
<img src="docs/Spark/Spark%20Jobs%20Notebook%20Deep%20Dive__.png" alt="Spark jobs of a notebook, details" width="100%">
<img src="docs/Spark/Spark%20DataFrame%20Notebook%20Deep%20Dive.png" alt="Spark SQL and DataFrame queries of a notebook" width="100%">

The standalone cluster itself, with its master, two workers and a running executor:

<img src="docs/Spark/Spark%20Master.png" alt="Spark Master" width="100%">
<p align="center">
<img src="docs/Spark/Spark%20Worker%201.png" alt="Spark Worker 1" width="49%">
<img src="docs/Spark/Spark%20Worker%202.png" alt="Spark Worker 2" width="49%">
</p>
<img src="docs/Spark/Spark%20Running%20Executor%201.png" alt="A running Spark executor" width="100%">

</details>

<details>
<summary><b>JupyterLab evidence for Phase 2</b></summary>

<br>

Notebook `02` (cleaning, Spark SQL and exploration):

<img src="docs/Jupyter%20Lab/Distributed%20Processing%20and%20EDA%20Notebook.png" alt="Notebook 02, distributed processing and EDA" width="100%">

Notebook `03` (analogue sensors):

<img src="docs/Jupyter%20Lab/Analogue%20Sensors%20Notebook.png" alt="Notebook 03, analogue sensors" width="100%">
<p align="center">
<img src="docs/Jupyter%20Lab/Analogue%20Sensors%20Distribution.png" alt="Distribution of analogue sensors" width="49%">
<img src="docs/Jupyter%20Lab/Correlation%20Of%20Analogue%20Signals.png" alt="Correlation of analogue signals" width="49%">
</p>

Notebook `04` (digital sensors, time and failures):

<img src="docs/Jupyter%20Lab/Digital%20Sensors%20Notebook.png" alt="Notebook 04, digital sensors" width="100%">
<img src="docs/Jupyter%20Lab/Activation%20By%20Compressor%20State.png" alt="Signal activation by compressor state" width="100%">

</details>

---

## 🚦 Phase 3: distributed processing and performance

**One task, four engines.** For every reading, group by month and calculate the number of readings, the sum and the average of `Motor_current`. The same result must come out of every engine.

| Engine                | How it runs                                                                                                   |
| --------------------- | ------------------------------------------------------------------------------------------------------------- |
| **Pandas**            | `groupby("month")` in one Python process, reading a local TSV file                                            |
| **Hadoop MapReduce**  | Hadoop Streaming with `mapper.py`, `combiner.py` and `reducer.py` on YARN, reading from HDFS, one reduce task |
| **PySpark RDD**       | `map` followed by `reduceByKey` on the standalone cluster (2 workers), reading from HDFS                      |
| **PySpark DataFrame** | `groupBy` with distributed aggregations, same cluster, reading from HDFS                                      |

**Input sizes.** 10%, 50% and 100% of the 1.5 million readings, sampled with a fixed seed (42) and reduced to the two columns the task needs (`month`, `motor_current`): 1.2 MB, 6.1 MB and 12.2 MB. Because Spark's fraction sampling is approximate, the percentages are not exact row counts.

```bash
hadoop jar hadoop-streaming-3.3.6.jar \
  -files mapper.py,combiner.py,reducer.py \
  -mapper "python3 mapper.py" -combiner "python3 combiner.py" -reducer "python3 reducer.py" \
  -input /project/phase3/input_100 -output /project/phase3/mr_bench_<run> -numReduceTasks 1
```

The combiner adds counts and sums for each mapper before the shuffle. That is safe because addition can be applied twice; an average could not be combined this way, so it is only computed in the reducer.

### Correctness

Every engine returned the same monthly table as Pandas at all three input sizes (the benchmark run records **MATCH** for 12 of 12 comparisons).

### Execution time

| Input |     Pandas | Hadoop MapReduce | PySpark RDD | PySpark DataFrame |
| :---: | ---------: | ---------------: | ----------: | ----------------: |
|  10%  | **0.35 s** |          75.37 s |     11.62 s |            9.99 s |
|  50%  | **0.75 s** |          44.07 s |     11.44 s |           10.06 s |
| 100%  | **1.84 s** |          40.08 s |      3.81 s |            6.15 s |

<img src="docs/figures/readme_phase3_times.png" alt="Execution time by input size" width="100%">

<img src="docs/figures/readme_phase3_ratio.png" alt="Time relative to Pandas" width="70%">

<details>
<summary><b>Notebook evidence for Phase 3</b></summary>

<br>

<img src="docs/Jupyter%20Lab/Phase%203%20Comparison%20Notebook.png" alt="Phase 3 comparison notebook" width="100%">

</details>

### How to read these numbers

- **Pandas wins at every size.** The task is small: 12 MB fits in memory and needs no cluster. Its time grows with the data (5.2 times more time for 10 times more rows), as expected.
- **MapReduce is the slowest, 22 times Pandas on the full input.** A Hadoop job pays a fixed price before any work starts: YARN has to start an Application Master container, then a container per task, each launching a JVM and a Python process, and the result is written back to HDFS. For 12 MB that overhead is almost the whole run time.
- **Spark sits in between** (2 to 3 times Pandas on the full input). It keeps its executors alive and works in memory, so it avoids most of the MapReduce overhead. RDD and DataFrame **have no consistent winner**: DataFrame was slightly faster at 10% and 50%, RDD at 100%. DataFrames normally have the edge because the Catalyst optimiser runs in the JVM, whereas RDD code runs Python functions row by row, but at this size the difference is lost in the noise.
- **Larger inputs were not slower for the cluster engines.** MapReduce took 75 s at 10% and 40 s at 100%; Spark also got faster. This points to warm-up effects of the first runs on a cold cluster (JVM start, container allocation, caches), not to a property of the data. It is a reminder that a single run per condition is a weak measurement.

### Limits of this comparison

- **One run per engine and size**, no warm-up protocol and no repetitions, so small differences (RDD against DataFrame) are not meaningful.
- **End-to-end times:** Pandas reads a local file while Hadoop and Spark read from HDFS, and the cluster engines include start-up. This compares whole workflows, not only the aggregation.
- **The data is too small to show the benefit of distribution.** All numbers describe one laptop running 14 containers, not a real cluster. Distributed engines pay off when the data no longer fits in the memory of one machine.

---

## 📡 Phase 4: real-time analytics with Structured Streaming

We chose **Structured Streaming** over MLlib. The data has no label column and only **four** reported leaks, too few to train and test a classifier honestly. The sensors, on the other hand, are a natural stream, and the Phase 2 findings suggest a simple rule that can run on it.

```mermaid
flowchart LR
    S["Producer<br/>one CSV file every 3 s<br/>10 min of sensor data each"] --> R["readStream<br/>file source"]
    R --> T["Transformations<br/>drop nulls, filter current<br/>is_loaded flag"]
    T --> W["30 min windows<br/>sliding every 10 min<br/>watermark 10 min"]
    W --> A["Alert rule<br/>under load >= 80 %"]
    W --> O["Updated results<br/>printed every batch<br/>saved as CSV"]
    classDef n fill:#E3F4FD,stroke:#4FA8D8,color:#0B3C5D;
    classDef k fill:#0B3C5D,stroke:#0B3C5D,color:#ffffff;
    class S,R,T,W,O n;
    class A k;
```

**The replay.** Four hours of real readings around leak #2 (29 May 2020, 22:00 to 02:00) are cut into 24 files of 10 sensor minutes each. A producer drops one file into a folder every 3 seconds. Spark reads each new file as it appears (`maxFilesPerTrigger = 1`, trigger every second), checkpoints its state and updates the windows.

| Requirement                   | How it is met                                                                                                                              |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------ |
| Simulated real-time ingestion | 24 files written one after another; Spark's file source picks them up                                                                      |
| Streaming transformations     | null removal, filter on `Motor_current`, `DV_electric` renamed, `is_loaded` flag                                                           |
| Aggregations                  | readings, % under load, average current, average `TP3`, maximum oil temperature                                                            |
| Window-based analysis         | **30 minute event-time windows sliding every 10 minutes**, watermark of 10 minutes                                                         |
| Continuously updated results  | updated windows printed after every micro-batch; final state saved to `results/phase4/windows.csv`                                         |
| Latency                       | per batch, from the moment a file is written until its windows are available (`latency.csv`), plus Spark's own batch time (`progress.csv`) |

### Result: the leak is visible in the stream

<img src="docs/figures/readme_stream_windows.png" alt="Streaming windows around leak 2" width="100%">

| Window             | Readings | Under load | Avg current |   Alert   |
| ------------------ | -------: | ---------: | ----------: | :-------: |
| 22:50 to 23:20     |      181 |      25.4% |      2.35 A |           |
| 23:00 to 23:30     |      182 |      50.6% |      2.89 A |           |
| **23:10 to 23:40** |      181 |  **84.0%** |      4.77 A | **ALERT** |
| 23:20 to 23:50     |      182 |     100.0% |      5.65 A | **ALERT** |
| 23:30 to 00:00     |      181 |     100.0% |      5.61 A | **ALERT** |

- Before the leak the windows stay between **7% and 25%** under load, as in normal operation.
- The load starts climbing in the window ending at 23:20, **before** the reported start (23:30). The window ending at 23:30 already shows 50.6%.
- The **first alert** comes from the window ending at **23:40**, ten minutes after the reported start. From then on the load stays at 100%, the current near 5.6 A and the oil temperature keeps rising to about 76 °C. 16 of the 26 windows raised an alert; windows with fewer than 90 readings (the first and last ones) are ignored by the rule.
- This is **one event**. The rule was written after looking at it, so these results show that the pattern can be caught live, not how often the rule would give false alarms.

### Latency

| Measure                                                    |            Value |
| ---------------------------------------------------------- | ---------------: |
| End-to-end latency, median                                 |       **20.5 s** |
| End-to-end latency, maximum                                | 36.5 s (batch 2) |
| Spark batch processing time, median                        |        **1.5 s** |
| Batch processing time after the first five batches, median |            1.3 s |
| First batch (Spark start-up)                               |           31.6 s |

<img src="docs/figures/readme_stream_latency.png" alt="Streaming latency per micro-batch" width="100%">

**Interpretation.** The slow part is not the processing. A typical batch takes about **1.3 to 1.5 s**, less than the 3 s between files. The first batches were slow (31.6 s for the first, 4.5 s and 7.9 s for the next two) because Spark was still starting up, and the producer kept writing files meanwhile. Spark then had a **queue**: each file had to wait for the ones before it, so the latency began above 30 s and **fell steadily** to 8.7 s as Spark caught up. The small bump at batch 18 matches a 9.7 s batch. The latency we measured is therefore mostly **waiting time caused by the cold start**; once Spark has caught up, the time from data to updated result is a few seconds.

---

## 🔎 Insights

1. **A leaking compressor never rests.** It works under load 99.5% of the time against 14.3% normally, and is off 0.3% of the time against 55.8%.
2. **Leaks leave a clear thermal and electrical signature:** current 5.5 A against 2.0 A, oil 75.6 °C against 62.4 °C, `TP3` 8.3 bar against 9.0 bar, `TP2` 8.1 bar against 1.2 bar.
3. **The strongest separating signals are `DV_pressure`, `DV_electric`, `H1`, `COMP`, `MPG` and `TP2`.** `DV_pressure` is 6.6 standard deviations higher during leaks.
4. **The warning is short, not a day long.** Daily averages before a leak stay close to normal; continuous load begins about 10 to 20 minutes before the reported start in the leaks we could inspect at that resolution.
5. **The same pattern can be caught in real time:** a 30 minute window alert fired ten minutes after the reported start, with a batch time of about 1.5 s.
6. **Relationships depend on the operating state.** `TP2` and `TP3` have r ≈ 0 overall but about -0.6 and +0.8 inside two states, so global statistics hide real structure.
7. **Some signals are redundant or unreliable.** `TP3` and `Reservoirs` are identical (r = 1.000); `Oil_level` is on in 90% of readings and cannot be used as a low-oil alarm.
8. **17.8% of the period has no data**, including a 48 hour gap in April. Any analysis must treat time carefully.
9. **At this data size, a single machine wins.** Pandas was 2 to 22 times faster than the cluster engines.

## 💡 Recommendations

1. **Alert on continuous operation.** Raise a maintenance warning when the compressor stays under load, with the current near 5.5 A, for most of a 30 minute window. Add the rise in oil temperature as a second condition to reduce false alarms.
2. **Judge every sensor against its own operating state.** Thresholds and outlier rules should be set separately for off, offloaded and under load; a single global limit misclassifies healthy behaviour.
3. **Validate the rule before relying on it.** Collect more labelled failures (we had four), measure false alarms over long normal periods, and only then consider a trained model such as MLlib.
4. **Fix the data collection.** Investigate the gaps (17.8% of the time), clarify what `Oil_level` really measures, and drop duplicated signals (`Reservoirs`, and `MPG` next to `COMP`) from future models.
5. **Choose the engine to match the data.** Use Pandas or a single node for data of this size; move to Spark DataFrames when it grows beyond memory (a fleet of trains over several years). Prefer DataFrames to RDDs, and avoid MapReduce for short or iterative jobs.

## ⚠️ Limitations

- **Four failures from one train,** all air leaks. The findings describe this compressor and say nothing about other failure types.
- The failure table gives only start and end times; the data is **unlabelled** and the reported start may not be the true start of the fault.
- **A pattern is not a cause.** The tables show association between signals and leaks.
- Performance results are **single runs on one laptop**, with Docker memory limits; Phase 3 inputs are a two-column projection of the data.
- The streaming alert is **tuned on one event** and has no false alarm analysis; the replay is a simulation, with files carrying 10 sensor minutes each.

## ✅ Conclusion

Air leaks change how the compressor behaves in a way that is easy to see once the data is cleaned and read per operating state: it stops resting, draws more current and heats up. The signature appears within minutes of the reported start, which makes a **live alert** feasible, and Spark Structured Streaming caught it in a replay with batch times of about 1.5 seconds. The cluster itself is not needed for this data volume (Pandas was faster), but the pipeline (HDFS, PySpark, Streaming) is ready for the day the data grows.

---

## 📄 Report

The full written report is in [`docs/Reports/Metro_Air_Compressor_Analytics_Report.pdf`](docs/Reports/Metro_Air_Compressor_Analytics_Report.pdf).

---

## 🗂 Requirements checklist

| Requirement                                                                                 | Where it is                                                                                                                |
| ------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------- |
| Problem definition, 5 analytical questions                                                  | [The problem](#-the-problem)                                                                                               |
| Dataset name, URL, Five Vs                                                                  | [The dataset](#-the-dataset), [The Five Vs](#-the-five-vs)                                                                 |
| HDFS storage and structure                                                                  | [HDFS storage](#-hdfs-storage) · `logs/phase1_hdfs-*.log`                                                                  |
| Cleaning: missing, duplicates, invalid, inconsistent, outliers, features                    | [Phase 2](#-phase-2-cleaning-features-and-exploration) · `src/spark/clean_eda.py`                                          |
| DataFrames and Spark SQL analysis, joins, aggregations                                      | notebook `02`                                                                                                              |
| Visualisations with interpretation                                                          | `docs/figures/` · notebooks `02` to `05`                                                                                   |
| Hadoop Streaming `mapper.py` / `reducer.py` (with combiner)                                 | `src/mapreduce/` · [Phase 3](#-phase-3-distributed-processing-and-performance)                                             |
| PySpark DataFrame / SQL on the same task, comparison of the four engines, three input sizes | `src/spark/benchmark.py` · `results/phase3/`                                                                               |
| Advanced analytics (Structured Streaming): windows, continuous results, latency             | `src/spark/advanced_analytics.py` · `results/phase4/` · [Phase 4](#-phase-4-real-time-analytics-with-structured-streaming) |
| Insights (at least 5), recommendations (at least 3), limitations, conclusion                | [Insights](#-insights)                                                                                                     |
| Executed notebooks, scripts, terminal logs, libraries, setup                                | `notebooks/` · `scripts/` · `logs/` · [Quick start](#-quick-start) · [Python libraries](#python-libraries)                 |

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

### Run the four phases

| Phase | Command                       | Notes                                                                                |
| ----- | ----------------------------- | ------------------------------------------------------------------------------------ |
| 1     | `bash scripts/phase1_hdfs.sh` | loads the CSV and failures into HDFS, saves a log                                    |
| 2     | `bash scripts/phase2.sh`      | cleaning job, then notebooks `02`, `03` and `04` are executed and saved with outputs |
| 3     | `bash scripts/phase3.sh`      | Hadoop Streaming at 10%, 50% and 100%, then the Pandas, RDD and DataFrame benchmark  |
| 4     | `bash scripts/phase4.sh`      | streaming replay, then notebook `05`                                                 |

Phase 2 and 4 run Spark as `local[2]` by default. To use the standalone cluster: `export BDA_MASTER=spark://spark-master:7077`. On a laptop with 8 GB it helps to stop the services a phase does not need (for example YARN while running Spark), because 14 containers do not all fit.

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

| Library      | Version  |
| ------------ | -------- |
| numpy        | 1.26.4   |
| pandas       | 2.2.3    |
| pyarrow      | 17.0.0   |
| matplotlib   | 3.9.2    |
| seaborn      | 0.13.2   |
| scikit-learn | 1.5.2    |
| py4j         | 0.10.9.7 |
| jupyter      | 1.1.1    |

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
│   ├── phase1_hdfs.sh           loads the data into HDFS
│   ├── phase2.sh                cleaning job + Phase 2 notebooks
│   ├── phase3.sh                Hadoop Streaming runs + benchmark
│   └── phase4.sh                streaming replay + notebook
├── src/
│   ├── mapreduce/               mapper.py, combiner.py, reducer.py
│   ├── spark/                   clean_eda.py, benchmark.py, advanced_analytics.py
│   └── utils/                   timers.py
├── notebooks/
│   ├── 02_distributed_data_processing_and_eda.ipynb
│   ├── 03_analogue_sensor_behaviour_and_relationships.ipynb
│   ├── 04_digital_sensor_profiles_temporal_and_failure_analysis.ipynb
│   ├── phase3_performance_analysis.ipynb
│   └── 05_structured_streaming.ipynb
├── data/                        failures.csv; raw/ holds the dataset (not in Git)
├── results/                     phase3/ timings and outputs, phase4/ windows, latency
├── logs/                        terminal logs of every phase and the pre-flight
└── docs/
    ├── assets/                  diagrams
    ├── figures/                 charts produced by the notebooks
    ├── HDFS/                    NameNode web page screenshots
    ├── Spark/                   Spark master, workers, History Server and job screenshots
    ├── Jupyter Lab/             notebook screenshots
    └── Reports/                 final written report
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
