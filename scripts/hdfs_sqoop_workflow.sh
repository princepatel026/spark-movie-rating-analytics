#!/bin/bash
# ==============================================================================
# Syllabus Unit 3 & 4: HDFS Architecture & Apache Sqoop Commands
# ==============================================================================

echo "=== 1. HDFS Ingestion & Directory Setup ==="
# Create HDFS input and output directories
hdfs dfs -mkdir -p /tmp/spark_movie/
hdfs dfs -mkdir -p /tmp/output_data/spark_movie/

# Copy local datasets into HDFS blocks (128MB block distribution)
hdfs dfs -put -f movies.csv /tmp/spark_movie/
hdfs dfs -put -f ratings.csv /tmp/spark_movie/
hdfs dfs -put -f tags.csv /tmp/spark_movie/

# Verify HDFS storage and replication
hdfs dfs -ls -h /tmp/spark_movie/
hdfs fsck /tmp/spark_movie/ -files -blocks -locations

echo "=== 2. Apache Sqoop Data Transfer Simulation ==="
# Sqoop Import from MySQL / RDBMS into HDFS
sqoop import \
  --connect jdbc:mysql://localhost:3306/movielens_db \
  --username root \
  --password-file /user/root/.password \
  --table movies \
  --target-dir /tmp/spark_movie/movies_sqoop \
  --m 1 \
  --fields-terminated-by ','

# Sqoop Export: Exporting Spark Analytical Marts back into RDBMS
sqoop export \
  --connect jdbc:mysql://localhost:3306/movielens_db \
  --username root \
  --password-file /user/root/.password \
  --table annual_movie_ratings \
  --export-dir /tmp/output_data/spark_movie/agg_Ratings.csv \
  --input-fields-terminated-by ','
