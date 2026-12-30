-- ==============================================================================
-- Syllabus Unit 4: Apache Hive Architecture & HiveQL Querying
-- ==============================================================================

CREATE DATABASE IF NOT EXISTS movielens;
USE movielens;

-- 1. External Tables mapping directly to HDFS storage
CREATE EXTERNAL TABLE IF NOT EXISTS movies (
    movieId INT,
    title STRING,
    genres STRING
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/tmp/spark_movie/movies_table'
TBLPROPERTIES ("skip.header.line.count"="1");

CREATE EXTERNAL TABLE IF NOT EXISTS ratings (
    userId INT,
    movieId INT,
    rating FLOAT,
    timestamp BIGINT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/tmp/spark_movie/ratings_table'
TBLPROPERTIES ("skip.header.line.count"="1");

CREATE EXTERNAL TABLE IF NOT EXISTS tags (
    userId INT,
    movieId INT,
    tag STRING,
    timestamp BIGINT
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/tmp/spark_movie/tags_table'
TBLPROPERTIES ("skip.header.line.count"="1");

-- ==============================================================================
-- Analytical Queries using HiveQL (Sorting, Aggregating, Joins, Windowing)
-- ==============================================================================

-- Query 1: Aggregated ratings per year
SELECT from_unixtime(timestamp, 'yyyy') AS year, count(rating) AS ratings
FROM ratings
GROUP BY from_unixtime(timestamp, 'yyyy')
ORDER BY year DESC;

-- Query 2: Rating distribution with Window function
WITH t1 AS (
    SELECT rating,
           CASE WHEN rating BETWEEN 0 AND 2 THEN '0.0-2.0'
                WHEN rating BETWEEN 2.3 AND 4 THEN '2.5-4.0'
                ELSE '>4' END AS rating_bucket
    FROM ratings
),
t2 AS (
    SELECT rating_bucket, count(rating) AS counts
    FROM t1
    GROUP BY rating_bucket
)
SELECT rating_bucket, counts, round(counts * 100.0 / sum(counts) OVER (), 2) AS percentage
FROM t2;

-- Query 3: Top 10 popular movies via Joins and Ranking
SELECT m.title, count(DISTINCT r.userId) AS user_count
FROM ratings r
JOIN movies m ON r.movieId = m.movieId
GROUP BY m.title
ORDER BY user_count DESC
LIMIT 10;
