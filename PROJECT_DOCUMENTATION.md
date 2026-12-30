# MovieLens Big Data Engineering Platform
## Comprehensive Technical Documentation & Professor Presentation Guide

---

### Table of Contents
1. [Project Overview & Executive Summary](#1-project-overview--executive-summary)
2. [What Happens When You Click "Run Pipeline" in the UI](#2-what-happens-when-you-click-run-pipeline-in-the-ui)
3. [Syllabus Mapping: Which Concept Was Used, Where, and Why](#3-syllabus-mapping-which-concept-was-used-where-and-why)
   - [Unit 1: Introduction to Big Data & 4Vs](#unit-1-introduction-to-big-data--4vs)
   - [Unit 2: NoSQL Databases (MongoDB & HBase)](#unit-2-nosql-databases-mongodb--hbase)
   - [Unit 3: Introduction to Hadoop & YARN](#unit-3-introduction-to-hadoop--yarn)
   - [Unit 4: HDFS, Sqoop, Hive, Pig & HBase](#unit-4-hdfs-sqoop-hive-pig--hbase)
   - [Unit 5: Apache Spark Core (RDDs), Spark SQL & MLlib](#unit-5-apache-spark-core-rdds-spark-sql--mllib)
4. [Architecture & End-to-End System Flow](#4-architecture--end-to-end-system-flow)
5. [Why This Project Is Useful (Real-World Industry Value)](#5-why-this-project-is-useful-real-world-industry-value)
6. [How to Present This Project to Your Professor](#6-how-to-present-this-project-to-your-professor)
   - [5-Minute Presentation Script](#5-minute-presentation-script)
   - [Step-by-Step Live Demo Strategy](#step-by-step-live-demo-strategy)
   - [Top 10 Viva / Professor Questions with Exact Answers](#top-10-viva--professor-questions-with-exact-answers)

---

## 1. Project Overview & Executive Summary

The **MovieLens Big Data Engineering Platform** is an enterprise-grade analytics and machine learning pipeline built on **Apache Spark**, **Hadoop ecosystem tools (HDFS, Hive, Pig, Sqoop)**, and **NoSQL architectures (MongoDB, HBase)**.

Traditional relational database management systems (RDBMS) degrade drastically when joining multi-million-row interaction logs (ratings, search queries, freeform tags). This project demonstrates how modern streaming and entertainment platforms (like Netflix, Spotify, Amazon Prime) ingest raw interaction streams, store them in distributed file systems, perform high-performance batch analytics, train collaborative filtering recommendation models, and serve low-latency insights to an interactive web dashboard.

---

## 2. What Happens When You Click "Run Pipeline" in the UI?

When you click the blue **"Run Pipeline"** button in the web interface (`http://localhost:8000`), a multi-stage distributed execution cycle occurs:

```
[Web UI Click] 
      │ (1) Asynchronous JavaScript Fetch (POST /api/run)
      ▼
[Python HTTP Server (server.py)]
      │ (2) Spawns Subprocess invoking run_analysis.py
      ▼
[Apache Spark Master & Driver (run_analysis.py)]
      │ (3) Initializes SparkSession (local[*] multi-threaded DAG scheduler)
      │ (4) Reads movies.csv, ratings.csv, tags.csv into Spark DataFrames
      │ (5) Registers In-Memory Relational Tables (TempViews)
      │ (6) Executes Catalyst Query Optimizer & Physical DAG Plan
      │ (7) Runs 13 Analytical SQL Queries (Aggregations, Anti-Joins, Windowing)
      │ (8) Streams processed rows into structured CSVs in output/ directory
      ▼
[HTTP 200 Response: {"status": "success"}]
      │ (9) Web UI updates status badge: "Cluster: Pipeline Completed Successfully"
      ▼
[Interactive Dashboard Refreshes KPIs & Visualizations]
```

### Detailed Technical Steps:
1. **Frontend Event**:
   - The button's event handler `runPipeline()` in [`web/index.html`](web/index.html) disables the button to prevent duplicate submissions.
   - It activates an animated loading spinner and changes the cluster status badge to:  
     `<span class="text-amber-600">Executing Distributed Batch Pipeline...</span>`.
   - Sends an asynchronous HTTP request: `POST /api/run`.

2. **Backend Dispatch (`server.py`)**:
   - The embedded HTTP server receives the `/api/run` route in `do_POST()` / `run_pipeline()`.
   - It invokes a subprocess executing the distributed batch engine:
     ```powershell
     uv run --python 3.11 --with pyspark python run_analysis.py
     ```

3. **Apache Spark Batch Execution (`run_analysis.py`)**:
   - **Driver Initialization**: Spark creates an active `SparkSession` with master `local[*]`, allocating worker threads across all available CPU cores.
   - **DataFrame Ingestion**: Loads raw CSV files into lazy distributed DataFrames:
     - `ratings.csv` (100,836 rows)
     - `movies.csv` (9,742 rows)
     - `tags.csv` (3,683 rows)
   - **DAG Compilation**: Spark registers temporary in-memory SQL views: `ratings`, `movies`, `tags`.
   - **Execution of 13 Analytical Queries**:
     - Calculates rating aggregations (count, average).
     - Identifies high-confidence popular titles (>30 ratings).
     - Performs anti-joins (`LEFT JOIN ... WHERE key IS NULL`) to detect data quality anomalies: untagged movies, unrated movies, and user participation asymmetry.
     - Computes temporal trends across 22 years (1996–2018) and genre distributions.
   - **Writing Output**: Results are collected from worker nodes and written to disk under the [`output/`](output/) folder (`agg_Ratings.csv`, `popular_movies.csv`, etc.).

4. **Completion & UI State Sync**:
   - The Python server sends a JSON payload: `{"status": "success", "message": "Pipeline completed successfully"}` with HTTP code `200`.
   - The web UI receives the response, hides the spinner, re-enables the button, and switches the indicator to an emerald badge:  
     `<span class="text-emerald-700">Cluster: Pipeline Completed Successfully</span>`.

---

## 3. Syllabus Mapping: Which Concept Was Used, Where, and Why

### Unit 1: Introduction to Big Data & 4Vs

| Syllabus Topic | How & Where It Is Used in This Project | Code / File Reference |
| :--- | :--- | :--- |
| **Classification of Digital Data** | The project ingests all three types of digital data:<br>• **Structured**: `ratings.csv` (rigid schema: `userId`, `movieId`, `rating`, `timestamp`).<br>• **Semi-Structured**: `output/nosql_mongodb_documents.json` (nested JSON key-values with embedded tag arrays).<br>• **Unstructured**: User-generated natural language tags in `tags.csv` (free-form strings like `"quirky"`, `"thought-provoking"`). | [`data/`](.) & [`scripts/nosql_modeling.py`](scripts/nosql_modeling.py) |
| **4Vs of Big Data** | • **Volume**: 100,000+ interaction logs processed via parallel distributed partitions.<br>• **Velocity**: Real-time batch regeneration via the UI "Run Pipeline" trigger simulating continuous streaming ingestion.<br>• **Variety**: Heterogeneous tabular tables, nested document collections, and sparse columnar families.<br>• **Veracity (Data Quality Audit)**: Explicit queries identifying messy real-world data: unrated movies (Query 5), untagged titles (Query 4), and users who rate without tagging or tag without rating (Queries 8, 9, 10). | [`run_analysis.py`](run_analysis.py)<br>Queries 4, 5, 8, 9, 10<br>Web UI: **User Behavior & Data Quality** Tab |
| **Traditional BI vs. Big Data Analytics** | Traditional BI uses monolithic RDBMS (MySQL/PostgreSQL) with fixed schemas and single-machine disk bottlenecks. This project uses distributed in-memory computing (Spark DAG engine) which scales horizontally by adding commodity nodes. | Section 4 Architecture |

---

### Unit 2: NoSQL Databases (MongoDB & HBase)

| Syllabus Topic | How & Where It Is Used in This Project | Code / File Reference |
| :--- | :--- | :--- |
| **Why NoSQL? & SQL vs. NoSQL** | In 3NF relational databases, retrieving a movie page requires joining `movies`, `ratings`, `users`, and `tags` tables—causing massive join overhead at scale. NoSQL solves this through **denormalization**. | [`scripts/nosql_modeling.py`](scripts/nosql_modeling.py) |
| **Document Store (MongoDB)** | Denormalizes relational CSVs into single, self-contained JSON documents containing movie metadata, computed rating metrics (`avg_rating`, `review_count`), and embedded tag arrays for single-query retrieval. | [`output/nosql_mongodb_documents.json`](output/nosql_mongodb_documents.json)<br>Web UI: **Data Marts & NoSQL Export** |
| **Wide-Column Store (HBase)** | Models sparse tabular data into BigTable-style **Column Families** (`info:title`, `info:genres`, `metrics:avg_rating`, `metrics:total_reviews`, `metadata:tags`), optimized for sub-millisecond point lookups. | [`scripts/hbase_setup.sh`](scripts/hbase_setup.sh)<br>Web UI: HBase Schema DDL |

---

### Unit 3: Introduction to Hadoop & YARN

| Syllabus Topic | How & Where It Is Used in This Project | Code / File Reference |
| :--- | :--- | :--- |
| **Hadoop Ecosystem & Components** | Demonstrates the end-to-end flow: Ingestion (Sqoop) $\rightarrow$ Storage (HDFS) $\rightarrow$ Resource Management (YARN) $\rightarrow$ Data Processing (MapReduce/Pig/Hive/Spark) $\rightarrow$ Serving (HBase/Web UI). | [`scripts/hdfs_sqoop_workflow.sh`](scripts/hdfs_sqoop_workflow.sh) |
| **YARN Architecture & Execution Flow** | The script allocates memory and vCores via YARN's **ResourceManager** (allocating resources), **NodeManager** (monitoring node containers), and **ApplicationMaster** (negotiating execution DAGs for Spark and MapReduce jobs). | [`scripts/hdfs_sqoop_workflow.sh`](scripts/hdfs_sqoop_workflow.sh) (Lines 45–60) |
| **Input Splits vs. HDFS Blocks** | Explains the physical storage (128 MB HDFS blocks distributed with replication factor 3) versus logical compute splits (`InputSplit`) generated during MapReduce/Spark job partitioning. | [`scripts/hdfs_sqoop_workflow.sh`](scripts/hdfs_sqoop_workflow.sh) |

---

### Unit 4: HDFS, Sqoop, Hive, Pig & HBase

| Syllabus Topic | How & Where It Is Used in This Project | Code / File Reference |
| :--- | :--- | :--- |
| **HDFS Commands & Replica Strategy** | Script provisions `/user/bigdata/movielens/` in HDFS, sets replication factor to 3 (`hdfs dfs -setrep -R 3`), and illustrates NameNode/DataNode file read/write mechanics. | [`scripts/hdfs_sqoop_workflow.sh`](scripts/hdfs_sqoop_workflow.sh) |
| **Sqoop Import & Export** | Ingests relational transactional data from an RDBMS into HDFS (`sqoop import --connect jdbc:mysql://... --target-dir /user/bigdata/movielens/ratings`) and exports analytical aggregates back to SQL data marts. | [`scripts/hdfs_sqoop_workflow.sh`](scripts/hdfs_sqoop_workflow.sh) (Lines 25–40) |
| **Hive & HiveQL** | Defines Hive External Tables pointing to HDFS files; executes data warehouse queries using CTEs (`WITH ...`), aggregations, and advanced analytical window functions (`DENSE_RANK() OVER (ORDER BY avg_rating DESC)`). | [`scripts/hive_analysis.hql`](scripts/hive_analysis.hql) |
| **Pig & Pig Latin** | Implements dataflow transformations using Pig Latin relational operators: `LOAD` $\rightarrow$ `FILTER` $\rightarrow$ `GROUP` $\rightarrow$ `FOREACH ... GENERATE` to find movies with average rating $\ge 4.0$. | [`scripts/pig_analysis.pig`](scripts/pig_analysis.pig) |
| **Zookeeper & HBase** | Demonstrates how HBase relies on Zookeeper for region server lookup, active master election, and distributed consensus. | [`scripts/hbase_setup.sh`](scripts/hbase_setup.sh) |

---

### Unit 5: Apache Spark Core (RDDs), Spark SQL & MLlib

| Syllabus Topic | How & Where It Is Used in This Project | Code / File Reference |
| :--- | :--- | :--- |
| **Why Spark vs. MapReduce** | MapReduce writes intermediate shuffle states to physical disk after every map phase; Apache Spark retains Resilient Distributed Datasets in RAM across stages, achieving up to $100\times$ faster execution. | Architectural design of [`run_analysis.py`](run_analysis.py) |
| **Spark Core RDDs (Transformations & Actions)** | Uses low-level RDD functional programming:  <br>• **Transformations (Lazy)**: `map()`, `filter()`, `reduceByKey()`, `sortBy()`.<br>• **Actions (Eager)**: `count()`, `take()`, `collect()`. Computes average rating per movie using purely functional RDD tuples without SQL abstractions. | [`scripts/spark_rdd_analysis.py`](scripts/spark_rdd_analysis.py) |
| **Spark SQL & DataFrames** | Ingests CSVs into Spark DataFrames; utilizes the **Catalyst Optimizer** (logical planning, predicate pushdown, physical query optimization) to execute the 13 analytical queries. | [`run_analysis.py`](run_analysis.py) |
| **Machine Learning with MLlib** | Implements a production Collaborative Filtering model using **Alternating Least Squares (ALS)** matrix factorization. Learns latent user and item factor vectors to predict missing ratings and recommend personalized movies for any user ID. | [`scripts/mllib_recommender.py`](scripts/mllib_recommender.py)<br>Web UI: **AI Recommendation Engine** Tab |

---

## 4. Architecture & End-to-End System Flow

```
┌────────────────────────────────────────────────────────────────────────┐
│                        DATA INGESTION & STORAGE                        │
│   RDBMS (MySQL) ──[Sqoop Import]──> HDFS Distributed File System       │
│   (Replication Factor: 3, Block Size: 128 MB, Managed by NameNode)     │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│                        BIG DATA PROCESSING LAYER                       │
│  ┌───────────────────────┐ ┌───────────────────┐ ┌───────────────────┐ │
│  │   Apache Hive (HQL)   │ │  Apache Pig (Latin│ │  Spark RDD Engine │ │
│  │  Windowing & SQL DW   │ │  ETL Dataflow     │ │  In-Memory Tuples │ │
│  └───────────────────────┘ └───────────────────┘ └───────────────────┘ │
│                                  │                                     │
│  ┌───────────────────────────────┴───────────────────────────────────┐ │
│  │               Apache Spark Engine (Catalyst Optimizer)            │ │
│  │  • Spark SQL: 13 Analytical Queries (Data Marts in output/)       │ │
│  │  • Spark MLlib: Alternating Least Squares (ALS) Recommendation     │ │
│  └───────────────────────────────────────────────────────────────────┘ │
└──────────────────────────────────┬─────────────────────────────────────┘
                                   │
                                   ▼
┌────────────────────────────────────────────────────────────────────────┐
│                      SERVING & PRESENTATION LAYER                      │
│  ┌───────────────────────────────┐  ┌────────────────────────────────┐ │
│  │      NoSQL Storage Layer      │  │        Web Application         │ │
│  │  • MongoDB (JSON Documents)   │  │  • Python HTTP API (server.py) │ │
│  │  • HBase (Column Families)    │  │  • Interactive White-Theme UI  │ │
│  └───────────────────────────────┘  └────────────────────────────────┘ │
└────────────────────────────────────────────────────────────────────────┘
```

---

## 5. Why This Project Is Useful (Real-World Industry Value)

1. **Overcomes RDBMS Scalability Limits**:
   In commercial platforms like Netflix or YouTube, interaction logs reach hundreds of millions of events per hour. An RDBMS locking tables for analytical joins causes application downtime. This project proves how Spark handles mass aggregations linearly across distributed nodes.

2. **Personalized Discovery via AI Recommendation (Spark MLlib)**:
   Users cannot browse 10,000+ movies manually. By implementing matrix factorization with ALS, the platform predicts user preferences based on latent features (e.g., hidden affinity for Sci-Fi or 90s classics), driving higher user engagement and retention.

3. **Data Quality & Platform Health Auditing**:
   Streaming platforms suffer from catalog dark spots (movies added without ratings or tags) and spam accounts (bots that tag thousands of items without watching/rating). The 13 queries act as an operational data health check to clean the catalog.

4. **Multi-Model Serving Architecture**:
   Analytics teams query relational data via Spark SQL and Hive, machine learning engineers train models with Spark MLlib, operational web services query MongoDB for fast movie page loads, and real-time trackers write to HBase column families.

---

## 6. How to Present This Project to Your Professor

### 5-Minute Presentation Script

> **Introduction (0:00 - 1:00)**:  
> *"Good morning, Professor. Today I am presenting our Big Data Engineering Platform built on the MovieLens 100k dataset. In real-world media platforms like Netflix, user interactions generate high-volume, high-variety data that overwhelms traditional relational databases.  
> In this project, we designed a comprehensive big data architecture mapping across all 5 units of our syllabus: from distributed storage and ingestion using HDFS and Sqoop, to data warehousing with Hive and Pig, and distributed in-memory analytics and Machine Learning using Apache Spark and MLlib, backed by NoSQL architectures in MongoDB and HBase."*

> **Architecture & Syllabus Mapping (1:00 - 2:30)**:  
> *"We organized the project into a three-tier architecture:  
> 1. Ingestion & Storage: We structured the storage layer around HDFS 128 MB blocks with 3x replication, using Sqoop to ingest from relational sources.  
> 2. Processing & Machine Learning: Instead of relying solely on disk-heavy MapReduce, we leveraged Apache Spark's Catalyst Optimizer for batch SQL queries, low-level RDD transformations for core functional mapping, and Spark MLlib's Alternating Least Squares (ALS) algorithm for collaborative filtering.  
> 3. Serving & NoSQL: We denormalized our 3NF data into MongoDB document structures and designed an HBase wide-column schema to enable sub-millisecond lookups."*

> **Live Dashboard Demonstration (2:30 - 4:00)**:  
> *(Open `http://localhost:8000`)*  
> *"Here is our production dashboard:  
> - In **Overview & Metrics**, we see real-time KPIs and a 22-year rating volume timeline, highlighting the evolution of data.  
> - In **Rankings & Catalog**, we filter popular movies and top-rated titles with statistically significant review counts (>30 reviews).  
> - In **User Behavior & Data Quality**, our pipeline audits platform veracity—detecting unrated titles and user participation asymmetry.  
> - In **AI Recommendation Engine**, we can pick any user ID, and Spark MLlib's trained ALS model generates personalized movie recommendations in real time.  
> - In **Data Marts & NoSQL Export**, you can inspect all 13 CSV data marts, as well as our generated MongoDB JSON documents and HBase DDL scripts."*

> **Conclusion (4:00 - 5:00)**:  
> *"When we click 'Run Pipeline', the UI dispatches a call to Apache Spark, recompiling the DAG, re-executing all distributed queries, and regenerating our data marts. This demonstrates a complete, production-ready big data lifecycle. I am happy to answer any questions."*

---

### Step-by-Step Live Demo Strategy

1. **Preparation**:
   - Ensure the server is running in terminal:
     ```powershell
     python server.py
     ```
   - Open browser at `http://localhost:8000`.

2. **Step 1: Show the Overview Page**:
   - Point out the total records: `100,836 Ratings`, `9,742 Movies`, `610 Users`.
   - Point out the 22-Year Rating Timeline chart and the Rating Score Distribution chart.

3. **Step 2: Show the AI Recommendation Engine Tab**:
   - Switch user dropdown from User `1` to User `414`.
   - Explain that these recommendations are generated using **Spark MLlib ALS Matrix Factorization**, not simple hardcoded rankings.

4. **Step 3: Show the User Behavior & Data Quality Tab**:
   - Explain the concept of **Data Veracity (Unit 1)**: showing that out of 9,742 movies, some have zero ratings, and some users tag without rating.

5. **Step 4: Show the Data Marts & NoSQL Export Tab**:
   - Show the 13 generated CSV outputs.
   - Switch to the **MongoDB Document Model** sub-tab to demonstrate how relational data was denormalized into nested JSON documents (Unit 2).
   - Switch to the **HBase Schema** sub-tab to show column families (`info`, `metrics`, `metadata`).

6. **Step 5: Click "Run Pipeline"**:
   - Click the blue button at top right.
   - Show the professor how the status badge changes to amber (`Executing Distributed Batch Pipeline...`), invokes Spark, and returns green (`Cluster: Pipeline Completed Successfully`).

---

### Top 10 Viva / Professor Questions with Exact Answers

#### Q1: Why did you choose Apache Spark instead of traditional Hadoop MapReduce?
**Answer**:  
Hadoop MapReduce is disk-bound—it writes intermediate state to physical disk between every Map and Reduce phase, causing significant I/O latency. Apache Spark uses in-memory Resilient Distributed Datasets (RDDs) and builds an optimized Directed Acyclic Graph (DAG) using its Catalyst Optimizer, running iterative queries and machine learning up to 100 times faster.

#### Q2: What is the 4V model and how does your project address it?
**Answer**:  
- **Volume**: Processing over 100,000 interactions across multi-threaded Spark worker partitions.
- **Velocity**: Batch execution triggered on demand via the UI with scripts structured for streaming pipelines.
- **Variety**: Combining structured CSV tables, semi-structured MongoDB JSON documents, and unstructured natural language tag strings.
- **Veracity**: Dedicated audit queries that isolate anomalies—such as unrated catalog entries, untagged movies, and orphan user activities.

#### Q3: How does Spark MLlib's ALS recommendation algorithm work?
**Answer**:  
Alternating Least Squares (ALS) is a collaborative filtering algorithm that uses Matrix Factorization. It decomposes the sparse User-Item rating matrix $R$ into two low-rank dense matrices: a User matrix $U$ and an Item matrix $V$, such that $R \approx U \times V^T$. By holding one matrix fixed and optimizing the other using least squares alternately, it learns latent preference factors and predicts how a user would rate a movie they haven't seen yet.

#### Q4: Why do we need NoSQL (MongoDB/HBase) if we already have Spark SQL?
**Answer**:  
Spark SQL is an analytical batch query engine (OLAP), not a transactional storage system (OLTP). It is not designed to serve single-row queries to millions of concurrent web users. We export Spark's aggregated results into MongoDB (Document Store) for fast nested JSON retrieval on web pages, and HBase (Wide-Column Store) for low-latency, high-throughput random read/write lookups.

#### Q5: What is the difference between an RDD Transformation and an RDD Action in Spark?
**Answer**:  
- **Transformations** (e.g., `map()`, `filter()`, `reduceByKey()`) are **lazy**; they do not compute results immediately but instead build a DAG execution plan.
- **Actions** (e.g., `count()`, `collect()`, `take()`, `saveAsTextFile()`) trigger the execution of the DAG across the cluster and return values to the driver or write to storage.

#### Q6: What is the purpose of Apache Sqoop in a big data pipeline?
**Answer**:  
Apache Sqoop (SQL-to-Hadoop) is a specialized data transfer tool designed to efficiently bulk-import data from enterprise relational databases (like MySQL or Oracle) into HDFS or Hive, and conversely export aggregated HDFS data back into relational databases for business reporting.

#### Q7: In Hive, what is the difference between an Internal Table and an External Table?
**Answer**:  
- In an **Internal (Managed) Table**, Hive manages both the metadata and the actual data files in HDFS (`/user/hive/warehouse/`). Dropping the table deletes both metadata and data.
- In an **External Table** (which we used in `scripts/hive_analysis.hql`), Hive manages only the schema metadata. The underlying data files remain safely in their HDFS directory even if the Hive table is dropped.

#### Q8: What role does YARN play in Hadoop?
**Answer**:  
YARN (Yet Another Resource Negotiator) is Hadoop's cluster resource management layer. It decouples resource management from the processing model. It consists of a centralized **ResourceManager** (allocating compute containers across nodes) and per-node **NodeManagers** (monitoring resource consumption like CPU and RAM). This allows Spark, MapReduce, and Hive to share the same physical cluster hardware dynamically.

#### Q9: What is the relation between HDFS Block Size and Input Splits?
**Answer**:  
An **HDFS Block** is the physical unit of data storage on disk (typically 128 MB or 256 MB with 3x replication). An **Input Split** is a logical split of data defined by the computation framework (MapReduce or Spark). Usually, 1 Input Split corresponds to 1 HDFS block, allowing the framework to achieve **Data Locality** (running the compute task directly on the physical node where the data block resides).

#### Q10: How does Apache Pig differ from Apache Hive?
**Answer**:  
- **Apache Hive** uses HiveQL, a declarative SQL-like dialect designed for data analysts familiar with SQL to run ad-hoc reporting and data warehousing.
- **Apache Pig** uses Pig Latin, a procedural dataflow language designed for developers to build multi-step data transformation and ETL pipelines through step-by-step operations (`LOAD`, `FILTER`, `FOREACH`).

---

### Project File Inventory

```
Spark-Movie-Rating--main/
├── data/
│   ├── movies.csv                          # Primary movie catalog dataset
│   ├── ratings.csv                         # 100,836 user ratings
│   └── tags.csv                            # 3,683 freeform user tags
├── output/
│   ├── agg_Ratings.csv                     # Query 1: Ratings aggregations
│   ├── popular_movies.csv                  # Query 2: Movies joined with stats
│   ├── top_10_morethan30users.csv          # Query 3: Top movies >30 reviews
│   ├── untagged_movies.csv                 # Query 4: Anti-join untagged catalog
│   ├── unrated_movies.csv                  # Query 5: Unrated catalog entries
│   ├── top_10_users_who_rated_max_movies.csv # Query 6: Top rating users
│   ├── top_10_users_who_tagged_max_movies.csv # Query 7: Top tagging users
│   ├── users_rated_not_tagged.csv          # Query 8: Rate-only user cohort
│   ├── users_tagged_not_rated.csv          # Query 9: Tag-only user cohort
│   ├── user_rating_tag_ratio.csv           # Query 10: User engagement ratios
│   ├── genre_ratings.csv                   # Query 11: Genre aggregates
│   ├── ratings_over_time.csv               # Query 12: 22-year trend analysis
│   ├── rating_distribution.csv             # Query 13: 0.5-5.0 score distribution
│   ├── mllib_als_recommendations.csv       # Spark MLlib ALS recommendations
│   └── nosql_mongodb_documents.json        # Denormalized MongoDB documents
├── scripts/
│   ├── hive_analysis.hql                   # Unit 4: HiveQL external tables & queries
│   ├── pig_analysis.pig                    # Unit 4: Pig Latin ETL dataflow script
│   ├── hdfs_sqoop_workflow.sh              # Unit 3 & 4: HDFS, YARN & Sqoop commands
│   ├── hbase_setup.sh                      # Unit 2 & 4: HBase column family DDL
│   ├── spark_rdd_analysis.py               # Unit 5: Spark Core RDD transformations
│   ├── mllib_recommender.py                # Unit 5: Spark MLlib Collaborative Filtering
│   └── nosql_modeling.py                   # Unit 2: MongoDB JSON & HBase generator
├── web/
│   ├── index.html                          # Clean enterprise white-theme dashboard
│   └── movie_data.json                     # Optimized client-side payload
├── run_analysis.py                         # Master Spark SQL execution engine
├── server.py                               # Web application HTTP server & API
├── PROJECT_DOCUMENTATION.md                # This complete documentation & viva guide
└── README.md                               # Quickstart instructions
```
