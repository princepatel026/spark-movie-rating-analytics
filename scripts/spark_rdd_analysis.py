"""
Syllabus Unit 5: Apache Spark RDD Programming
Demonstrates Core RDD Transformations & Actions on MovieLens Data.
"""
import sys
import os
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from datetime import datetime

def main():
    spark = SparkSession.builder \
        .appName("Unit 5: Spark Core RDD Analysis") \
        .master("local[*]") \
        .getOrCreate()
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    print("=== Spark RDD Programming (Unit 5) ===")

    # 1. Loading Text into RDD
    lines = sc.textFile("ratings.csv")
    header = lines.first()
    rdd = lines.filter(lambda row: row != header).map(lambda line: line.split(","))

    # RDD Transformation 1: Map to (movieId, (rating, 1))
    movie_ratings = rdd.map(lambda cols: (int(cols[1]), (float(cols[2]), 1)))

    # RDD Transformation 2: ReduceByKey to compute sum and count per movie
    reduced = movie_ratings.reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))

    # RDD Transformation 3: Map to (movieId, avg_rating, count)
    avg_ratings = reduced.mapValues(lambda total_cnt: (round(total_cnt[0] / total_cnt[1], 2), total_cnt[1]))

    # RDD Transformation 4: Filter movies with count > 30 and SortBy rating desc
    filtered_sorted = avg_ratings.filter(lambda x: x[1][1] > 30).sortBy(lambda x: x[1][0], ascending=False)

    # RDD Action: take(5)
    print("\n--- RDD Action take(5) Top Movies by Rating (>30 reviews) ---")
    top5 = filtered_sorted.take(5)
    for mid, stats in top5:
        print(f"Movie ID {mid}: Avg Rating = {stats[0]} ★ ({stats[1]} reviews)")

    # RDD Action: count()
    total_rated_movies = reduced.count()
    print(f"\nTotal Movies Evaluated via RDD: {total_rated_movies}")

    spark.stop()
    print("=== RDD Execution Completed Successfully ===")

if __name__ == "__main__":
    main()
