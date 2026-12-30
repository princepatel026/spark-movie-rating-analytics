"""
Syllabus Unit 5: Machine Learning with MLlib
Collaborative Filtering Recommendation Engine using Alternating Least Squares (ALS).
"""
import sys
import os
import csv
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.ml.recommendation import ALS

BASE_DIR = Path(__file__).resolve().parent.parent

def main():
    spark = SparkSession.builder \
        .appName("Unit 5: Spark MLlib Recommendation Engine") \
        .master("local[*]") \
        .config("spark.driver.memory", "4g") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    print("=== Training Spark MLlib ALS Recommendation Model ===")
    ratings_path = str(BASE_DIR / "ratings.csv")
    movies_path = str(BASE_DIR / "movies.csv")

    ratings = spark.read.csv(ratings_path, header=True, inferSchema=True)
    movies = spark.read.csv(movies_path, header=True, inferSchema=True)

    # Configure ALS model
    als = ALS(
        maxIter=5,
        regParam=0.01,
        userCol="userId",
        itemCol="movieId",
        ratingCol="rating",
        coldStartStrategy="drop"
    )
    model = als.fit(ratings)

    # Generate Top 5 Recommendations for 10 Users
    sample_users = spark.createDataFrame([(u,) for u in range(1, 11)], ["userId"])
    recs = model.recommendForUserSubset(sample_users, 5)

    # Flatten recommendations and join with movie titles
    from pyspark.sql.functions import explode, col
    flat_recs = recs.select("userId", explode("recommendations").alias("rec")) \
                    .select("userId", col("rec.movieId").alias("movieId"), col("rec.rating").alias("predicted_score"))

    labeled_recs = flat_recs.join(movies, on="movieId", how="left") \
                            .select("userId", "title", "genres", "predicted_score") \
                            .orderBy("userId", col("predicted_score").desc())

    # Save to CSV
    output_dir = BASE_DIR / "output"
    output_path = output_dir / "mllib_als_recommendations.csv"
    
    rows = [r.asDict() for r in labeled_recs.collect()]
    if rows:
        with open(output_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=["userId", "title", "genres", "predicted_score"])
            writer.writeheader()
            for row in rows:
                row["predicted_score"] = round(float(row["predicted_score"]), 2)
                writer.writerow(row)
        print(f"[MLlib Unit 5] Saved personalized recommendations to {output_path}")

    spark.stop()
    print("=== MLlib ALS Processing Finished ===")

if __name__ == "__main__":
    main()
