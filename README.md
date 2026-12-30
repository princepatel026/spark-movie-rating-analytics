# 🎬 Big Data Engineering: MovieLens Analytics (Syllabus Units 1 – 5)

An end-to-end **Big Data Analytics & Engineering** project aligned with the official Big Data curriculum (Units 1 to 5). It demonstrates distributed data ingestion, NoSQL modeling, Hadoop HDFS storage, Apache Sqoop, Apache Hive / HiveQL, Apache Pig, Apache Spark RDDs & Spark SQL, and machine learning recommendations using Spark MLlib ALS.

The project works with three core datasets:
- **`movies.csv`** — movie ID, title, and genres (Structured)
- **`ratings.csv`** — user ID, movie ID, rating, and timestamp (Structured time-series)
- **`tags.csv`** — user ID, movie ID, tag, and timestamp (Semi-structured freeform text)

---

## 📚 Big Data Syllabus Alignment Matrix

| Syllabus Unit | Core Curriculum Topics | Exact Project Implementation | File / Script Location |
|---|---|---|---|
| **Unit 1: Introduction to Big Data** | • Digital Data Classification<br>• Structured vs Semi-Structured<br>• 4Vs of Big Data<br>• Traditional BI vs Big Data | • Structured (`movies.csv`, `ratings.csv`), Semi-structured (`tags.csv`), and Unstructured tag notes.<br>• Volume (100K+ matrix), Velocity (1996-2018 timestamp stream), Variety (relational + text), Veracity (cleansing nulls & unrated anomalies).<br>• Scalability comparison between single-node RDBMS and distributed clusters. | [`run_analysis.py`](run_analysis.py)<br>Web UI Tab: *Unit 1* |
| **Unit 2: NoSQL** | • What is NoSQL?<br>• Types of NoSQL<br>• SQL vs NoSQL<br>• Advantages in Industry | • **MongoDB Document Store**: Transforms relational tables into rich nested JSON documents with embedded tag lists and precomputed rating statistics.<br>• **Apache HBase Column-Family**: Table `movies_catalog` with RowKey `movieId` and Column Families `info`, `stats`, and `tags`. | [`scripts/nosql_modeling.py`](scripts/nosql_modeling.py)<br>[`output/nosql_mongodb_documents.json`](output/nosql_mongodb_documents.json)<br>[`scripts/hbase_setup.sh`](scripts/hbase_setup.sh) |
| **Unit 3: Introduction to Hadoop** | • Hadoop Ecosystem<br>• YARN Architecture<br>• Input Splits vs HDFS Blocks | • Data ingestion into 128MB HDFS block partitions.<br>• Relation between Input Splits and Spark executor partitions.<br>• YARN ResourceManager and NodeManager execution flow. | [`scripts/hdfs_sqoop_workflow.sh`](scripts/hdfs_sqoop_workflow.sh)<br>Web UI Tab: *Unit 3 & 4* |
| **Unit 4: HDFS, Sqoop, Hive, Pig & HBase** | • HDFS Daemons & Commands<br>• Sqoop Import / Export<br>• HiveQL Sorting, Joins, Windowing<br>• Pig Latin Relational Operators | • **HDFS Commands**: Ingesting datasets to `/tmp/spark_movie/` and saving outputs.<br>• **Sqoop**: Import from MySQL into HDFS and export of analytical marts.<br>• **HiveQL**: Declarative queries with `DENSE_RANK() OVER (...)`, CTEs, and aggregations.<br>• **Pig Latin**: `LOAD`, `FILTER`, `GROUP`, `FOREACH ... GENERATE`, and `STORE`. | [`scripts/hive_analysis.hql`](scripts/hive_analysis.hql)<br>[`scripts/pig_analysis.pig`](scripts/pig_analysis.pig)<br>[`scripts/hdfs_sqoop_workflow.sh`](scripts/hdfs_sqoop_workflow.sh) |
| **Unit 5: Apache Spark & MLlib** | • Spark Core RDDs<br>• RDD Transformations & Actions<br>• Spark SQL DataFrames<br>• Machine Learning with MLlib | • **Spark Core RDD**: Transformations (`map`, `filter`, `reduceByKey`, `sortBy`) vs Actions (`count`, `take`).<br>• **Spark SQL**: 13 analytical queries optimized via Catalyst query planner.<br>• **MLlib Collaborative Filtering**: ALS model predicting personalized movie recommendations. | [`scripts/spark_rdd_analysis.py`](scripts/spark_rdd_analysis.py)<br>[`scripts/mllib_recommender.py`](scripts/mllib_recommender.py)<br>[`output/mllib_als_recommendations.csv`](output/mllib_als_recommendations.csv) |

---

## ⚙️ Architecture / Workflow

```text
                    ┌──────────────────────┐
                    │   Movies CSV         │
                    └──────────┬───────────┘
                               │
                    ┌──────────▼───────────┐
                    │                      │
                    │      HDFS            │
                    │   Data Storage       │
                    │                      │
                    └──────────┬───────────┘
                               │
          ┌────────────────────┼────────────────────┐
          │                    │                    │
          ▼                    ▼                    ▼
   ┌─────────────┐      ┌─────────────┐      ┌─────────────┐
   │ Movies DF    │      │ Ratings DF  │      │  Tags DF    │
   └──────┬──────┘      └──────┬──────┘      └──────┬──────┘
          │                    │                    │
          └────────────────────┼────────────────────┘
                               ▼
                    ┌──────────────────────┐
                    │   Spark SQL / CTEs   │
                    │ Joins & Aggregations │
                    │ Window Functions     │
                    └──────────┬───────────┘
                               │
                               ▼
                    ┌──────────────────────┐
                    │ Analytical Outputs   │
                    │        CSV           │
                    └──────────┬───────────┘
                               ▼
                    ┌──────────────────────┐
                    │        HDFS          │
                    │   Output Directory   │
                    └──────────────────────┘
```

---

##  Tech Stack

| Category | Technology |
|---|---|
| Programming Language | **Python 3** |
| Big Data Processing | **Apache Spark / PySpark** |
| Query Engine | **Spark SQL** |
| Cloud Platform | **Google Cloud Platform (GCP)** |
| GCP Services | **Dataproc, Google Cloud Storage (GCS)** |
| Distributed Storage | **HDFS** |
| SQL / Data Warehouse Technology | **Apache Hive** |
| Development Environment | **Microsoft VS Code** |
| Notebook Environment | **JupyterLab** |
| Input Format | **CSV** |
| Output Format | **CSV** |

---

##  Data Engineering Pipeline

### 1. Data Ingestion

The Movies, Ratings, and Tags CSV files are placed in HDFS and loaded into Spark DataFrames.

```python
df_movies = spark.read \
    .format("csv") \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .load("/tmp/spark_movie/movies.csv")
```

Ratings and Tags use explicitly defined Spark schemas before loading the data.

### 2. Data Transformation

Unix timestamps in the Ratings and Tags datasets are converted into Spark `TimestampType` values.

```python
df_ratings = df_ratings.withColumn(
    "timestamp",
    from_unixtime("timestamp").cast(TimestampType())
)
```

### 3. Spark SQL Layer

The three DataFrames are registered as temporary SQL views:

```python
df_movies.createOrReplaceTempView("MOVIES")
df_ratings.createOrReplaceTempView("RATINGS")
df_tags.createOrReplaceTempView("TAGS")
```

Spark SQL is then used for aggregations, joins, CTEs, ranking, and analytical queries.

### 4. Output Generation

Analytical results are written back to HDFS as CSV files. The project uses `coalesce(1)` to generate a single output file for each analysis and writes results using overwrite mode.

---

## 📊 Analysis Performed

The project generates multiple analytical outputs, including:

1. **Aggregated number of ratings per year**
2. **Average monthly rating**
3. **Rating-level distribution**
4. **Movies tagged but not rated**
5. **Movies rated but not tagged**
6. **Top movies based on average rating and rating count**
7. **Tags per movie vs. tags per user**
8. **Users who tagged but did not rate movies**
9. **Ratings per user vs. ratings per movie**
10. **Predominant genre per rating level**
11. **Predominant tag per genre**
12. **Top 10 popular movies based on distinct users**
13. **Top 10 movies with more than 30 users reviewing them**

---

##  Generated Output Files

The analytical outputs are saved under the Spark movie output directory in HDFS.

| # | Output File | Analysis |
|---:|---|---|
| 1 | `agg_Ratings.csv` | Number of ratings aggregated by year |
| 2 | `avg_monthly_Ratings.csv` | Average rating by month |
| 3 | `distribution_ratings.csv` | Rating-level distribution and percentage |
| 4 | `tagged_not_rated.csv` | Movies tagged but not rated |
| 5 | `rated_not_tagged.csv` | Movies rated but not tagged |
| 6 | `top_10_avgratings&count_ratings.csv` | Top-ranked movies by average rating and rating count |
| 7 | `tags_per_movieVStags_per_user.csv` | Tags per movie compared with tags per user |
| 8 | `users_tagged_not_rate.csv` | Users who tagged but did not rate |
| 9 | `ratings_per_userVSratings_per_movie.csv` | Ratings per user compared with ratings per movie |
| 10 | `freq_genre_per_rating.csv` | Most frequent genre for each rating level |
| 11 | `freq_tag_per_genre.csv` | Most frequent tag for each genre |
| 12 | `popular_movies.csv` | Top 10 movies by distinct users who rated them |
| 13 | `top_10_morethan30users.csv` | Top 10 movies with more than 30 distinct reviewers |

---

##  Key Spark SQL Techniques

The project demonstrates practical Spark SQL techniques such as:

- `GROUP BY`
- `ORDER BY`
- `COUNT`
- `COUNT(DISTINCT ...)`
- `AVG`
- `ROUND`
- `CASE WHEN`
- `LEFT JOIN`
- `INNER JOIN`
- Common Table Expressions (**CTEs / WITH**)
- `DENSE_RANK()`
- Window functions
- Date/timestamp extraction
- Temporary SQL views
- Filtering with `HAVING`
- Data aggregation and comparison

---

##  GCP & Distributed Processing

The assignment documentation specifies an Apache Spark environment running on a **GCP cluster**, with **Dataproc/GCS** services, JupyterLab, and Apache Hive.

The documented processing flow is:

```text
CSV Files
   ↓
HDFS
   ↓
Spark DataFrames
   ↓
Spark SQL
   ↓
Analytical Results
   ↓
HDFS Output
```

The HDFS output directory is also checked through the HDFS Namenode UI after the analytical files are generated.

---

##  Project Structure

```text
Spark-Movie-Data-Analysis/
│
├── run_analysis.py          # Standalone PySpark pipeline runner (all 13 queries)
├── server.py                # Local web server & REST API for UI dashboard
├── web/
│   └── index.html           # Interactive Big Data Web Analytics Dashboard
├── Spark_MovieRating.ipynb  # Original PySpark analytical Jupyter Notebook
├── movies.csv               # Raw movies dataset
├── ratings.csv              # Raw user ratings dataset
├── tags.csv                 # Raw user tags dataset
├── README.md                # Project documentation
│
└── output/                  # Generated analytical CSV outputs
    ├── agg_Ratings.csv
    ├── avg_monthly_Ratings.csv
    ├── distribution_ratings.csv
    ├── tagged_not_rated.csv
    ├── rated_not_tagged.csv
    ├── top_10_avgratings&count_ratings.csv
    ├── tags_per_movieVStags_per_user.csv
    ├── users_tagged_not_rate.csv
    ├── ratings_per_userVSratings_per_movie.csv
    ├── freq_genre_per_rating.csv
    ├── freq_tag_per_genre.csv
    ├── popular_movies.csv
    └── top_10_morethan30users.csv
```

---

##  How to Run

### Option 1: Launch the Interactive Web UI Dashboard (Recommended)

Start the local analytics server:

```bash
python server.py
```

Then visit **`http://localhost:8000`** in your browser (it will open automatically).

From the Web UI, you can:
- View executive summary KPI cards (total movies, ratings, users, ratios).
- Explore all 13 analytical queries with syntax-highlighted Spark SQL code, query explanations, and searchable data tables.
- View Big Data architecture diagrams (4Vs, HDFS, Spark Catalyst Optimizer).
- Check the academic syllabus alignment and Viva defense preparation.
- Trigger the PySpark pipeline with the **"Run Spark Pipeline"** button.

Alternatively, you can open **`web/index.html`** directly in any web browser without running a server.

### Option 2: Run the PySpark Pipeline via CLI

Execute all 13 Spark SQL queries and export the CSV outputs:

```bash
uv run --python 3.11 --with pyspark python run_analysis.py
```

### Option 3: Run the Jupyter Notebook

Open:

```text
Spark_MovieRating.ipynb
```

Start a Spark session with Hive support:

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Spark with Hive") \
    .enableHiveSupport() \
    .getOrCreate()
```

Then execute the notebook cells sequentially.

---

##  HDFS Locations

### Input

```text
/tmp/spark_movie/movies.csv
/tmp/spark_movie/ratings.csv
/tmp/spark_movie/tags.csv
```

### Output

```text
/tmp/output_data/spark_movie/
```

---

##  Project Highlights

- Built a complete **distributed movie analytics pipeline** using PySpark.
- Processed **Movies, Ratings, and Tags** datasets using Spark DataFrames.
- Implemented explicit schemas for structured data ingestion.
- Converted Unix timestamps into Spark timestamps.
- Used **Spark SQL** for analytical querying.
- Applied SQL joins, CTEs, aggregations, and window functions.
- Generated multiple business-oriented movie analytics.
- Stored analytical results in **HDFS as CSV outputs**.
- Used `coalesce(1)` for single-file output generation.
- Demonstrated Spark execution in a **GCP cluster environment**.

---

##  Learning Outcomes

This project demonstrates practical experience with:

- Big Data processing
- Distributed data ingestion
- PySpark DataFrame operations
- Spark SQL analytics
- HDFS storage
- GCP-based Spark environments
- Data aggregation
- SQL joins and CTEs
- Window functions and ranking
- Timestamp transformation
- Batch analytical processing
- Structured CSV output generation

---

##  Project Files

| File | Description |
|---|---|
| `Spark_MovieRating.ipynb` | PySpark notebook containing the complete movie data analysis |
| `Spark_Ass2.pdf` | Assignment documentation and processing workflow |
| `README.md` | Project documentation |

---

## Project Summary

**Spark Movie Data Analysis** is a Big Data analytics project that uses **PySpark, Spark SQL, HDFS, and GCP Spark infrastructure** to transform raw movie-related datasets into structured analytical outputs. It demonstrates an end-to-end workflow from distributed data ingestion through SQL-based analysis and HDFS output generation.

---


