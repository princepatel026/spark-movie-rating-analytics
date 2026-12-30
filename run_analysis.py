"""
Spark Movie Rating Data Analysis
Executes all PySpark SQL analytical queries and exports outputs to the output directory.
"""
import os
import sys
import csv
from pathlib import Path

# Ensure worker processes use the same Python interpreter
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, StringType, TimestampType
from pyspark.sql.functions import from_unixtime

def save_df_to_csv(df, output_path):
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    rows = [row.asDict() for row in df.collect()]
    if rows:
        fieldnames = list(rows[0].keys())
    else:
        fieldnames = df.columns
    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)
    print(f"Saved {len(rows)} rows to {output_path}")

def main():
    base_dir = Path(__file__).resolve().parent
    output_dir = base_dir / "output"
    output_dir.mkdir(parents=True, exist_ok=True)

    print("Initializing Apache Spark Session...")
    spark = SparkSession.builder \
        .appName("Spark Movie Data Analysis") \
        .master("local[*]") \
        .config("spark.driver.memory", "4g") \
        .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")

    # 1. Ingestion
    print("\n--- 1. Ingesting Data ---")
    movies_path = str(base_dir / "movies.csv")
    ratings_path = str(base_dir / "ratings.csv")
    tags_path = str(base_dir / "tags.csv")

    df_movies = spark.read \
        .format("csv") \
        .option("header", "true") \
        .option("inferSchema", "true") \
        .load(movies_path)
    print("Movies Schema:")
    df_movies.printSchema()
    df_movies.show(5)

    # Ratings Schema
    ratings_schema = StructType([
        StructField("userId", IntegerType(), True),
        StructField("movieId", IntegerType(), True),
        StructField("rating", FloatType(), True),
        StructField("timestamp", IntegerType(), True),
    ])
    df_ratings = spark.read \
        .format("csv") \
        .option("header", "true") \
        .option("inferSchema", "false") \
        .schema(ratings_schema) \
        .load(ratings_path)
    df_ratings = df_ratings.withColumn("timestamp", from_unixtime("timestamp").cast(TimestampType()))
    print("Ratings Schema:")
    df_ratings.printSchema()
    df_ratings.show(5)

    # Tags Schema
    tags_schema = StructType([
        StructField("userId", IntegerType(), True),
        StructField("movieId", IntegerType(), True),
        StructField("tag", StringType(), True),
        StructField("timestamp", IntegerType(), True),
    ])
    df_tags = spark.read \
        .format("csv") \
        .option("header", "true") \
        .option("inferSchema", "false") \
        .schema(tags_schema) \
        .load(tags_path)
    df_tags = df_tags.withColumn("timestamp", from_unixtime("timestamp").cast(TimestampType()))
    print("Tags Schema:")
    df_tags.printSchema()
    df_tags.show(5)

    # Register temporary views
    df_movies.createOrReplaceTempView("MOVIES")
    df_ratings.createOrReplaceTempView("RATINGS")
    df_tags.createOrReplaceTempView("TAGS")

    # 2. Queries
    print("\n--- 2. Executing Analytical Queries ---")

    # Query 1: Aggregated number of ratings per year
    print("\n[1/13] Aggregated number of ratings per year")
    q1 = """
    SELECT year(timestamp) as year, count(rating) as ratings 
    FROM RATINGS 
    GROUP BY 1 
    ORDER BY year(timestamp) DESC
    """
    out1 = spark.sql(q1)
    out1.show(10)
    save_df_to_csv(out1, output_dir / "agg_Ratings.csv")

    # Query 2: Average Monthly number of ratings
    print("\n[2/13] Average Monthly number of ratings")
    q2 = """
    SELECT left(timestamp, 7) as year_month, avg(rating) as avg_rating
    FROM RATINGS 
    GROUP BY 1 
    ORDER BY left(timestamp, 7) DESC
    """
    out2 = spark.sql(q2)
    out2.show(10)
    save_df_to_csv(out2, output_dir / "avg_monthly_Ratings.csv")

    # Query 3: Ratings Level Distribution
    print("\n[3/13] Ratings Level Distribution")
    q3 = """
    WITH t1 AS (
        SELECT rating,
               CASE WHEN rating BETWEEN 0 AND 2 THEN '0.0-2.0'
                    WHEN rating BETWEEN 2.3 AND 4 THEN '2.5-4.0'
                    ELSE '>4' END AS rating_bucket
        FROM RATINGS
    ),
    t2 AS (
        SELECT rating_bucket, count(rating) AS counts
        FROM t1
        GROUP BY 1
        ORDER BY 1
    )
    SELECT rating_bucket, counts, counts * 100.0 / sum(counts) OVER () AS percentage
    FROM t2
    """
    out3 = spark.sql(q3)
    out3.show()
    save_df_to_csv(out3, output_dir / "distribution_ratings.csv")

    # Query 4: Movies Tagged but not Rated
    print("\n[4/13] Movies Tagged but not Rated")
    q4 = """
    WITH t1 AS (
        SELECT DISTINCT t.movieId 
        FROM TAGS AS t
        LEFT JOIN RATINGS AS r ON t.movieId = r.movieId
        WHERE r.movieId IS NULL
    )
    SELECT m.title 
    FROM MOVIES AS m
    INNER JOIN t1 ON m.movieId = t1.movieId
    ORDER BY 1
    """
    out4 = spark.sql(q4)
    out4.show(10)
    save_df_to_csv(out4, output_dir / "tagged_not_rated.csv")

    # Query 5: Movies Rated but not Tagged
    print("\n[5/13] Movies Rated but not Tagged")
    q5 = """
    WITH t1 AS (
        SELECT DISTINCT r.movieId 
        FROM RATINGS AS r
        LEFT JOIN TAGS AS t ON t.movieId = r.movieId
        WHERE t.movieId IS NULL
    )
    SELECT m.title 
    FROM MOVIES AS m
    INNER JOIN t1 ON m.movieId = t1.movieId
    ORDER BY 1
    """
    out5 = spark.sql(q5)
    out5.show(10)
    save_df_to_csv(out5, output_dir / "rated_not_tagged.csv")

    # Query 6: Rated but untagged movies (With more than 30 user ratings) -- Top Movies
    print("\n[6/13] Top Movies in terms of avg rating and number of ratings (untagged, >30 ratings)")
    q6 = """
    WITH t1 AS (
        SELECT movieId
        FROM RATINGS
        GROUP BY 1
        HAVING count(DISTINCT userId) > 30
    ),
    t2 AS (
        SELECT t1.movieId 
        FROM t1
        LEFT JOIN TAGS AS t ON t1.movieId = t.movieId
        WHERE t.movieId IS NULL
    ),
    t3 AS (
        SELECT m.title, m.movieId 
        FROM MOVIES AS m
        INNER JOIN t2 ON m.movieId = t2.movieId
    ),
    t4 AS (
        SELECT t3.title, avg(r.rating) AS avg_rating,
               dense_rank() OVER (ORDER BY avg(r.rating) DESC) AS avg_rank
        FROM t3 
        LEFT JOIN RATINGS AS r ON t3.movieId = r.movieId
        GROUP BY 1
    ),
    t5 AS (
        SELECT t3.title, count(rating) AS counts,
               dense_rank() OVER (ORDER BY count(rating) DESC) AS count_rank
        FROM t3 
        LEFT JOIN RATINGS AS r ON t3.movieId = r.movieId
        GROUP BY 1
    )
    SELECT t4.title AS Movie_title1, t4.avg_rank, round(t4.avg_rating, 4) AS avg_rating,
           t5.title AS Movie_title2, t5.count_rank, t5.counts
    FROM t4 
    INNER JOIN t5 ON t4.avg_rank = t5.count_rank
    WHERE t4.avg_rank <= 10 AND t5.count_rank <= 10
    """
    out6 = spark.sql(q6)
    out6.show()
    save_df_to_csv(out6, output_dir / "top_10_avgratings&count_ratings.csv")

    # Query 7: Tags per movie vs Tags per User
    print("\n[7/13] Tags per movie vs Tags per User")
    q7 = """
    WITH t1 AS (
        SELECT '1' AS key, round((sum(CASE WHEN tag IS NOT NULL THEN 1 ELSE 0 END) / count(DISTINCT movieId)), 2) AS tags_per_movie
        FROM TAGS
    ),
    t2 AS (
        SELECT '1' AS key, (sum(CASE WHEN tag IS NOT NULL THEN 1 ELSE 0 END) / count(DISTINCT userId)) AS tags_per_user
        FROM TAGS
    )
    SELECT t1.tags_per_movie, t2.tags_per_user,
           CASE WHEN tags_per_user > tags_per_movie THEN 'tags_per_user is higher'
                ELSE 'tags_per_movie is higher' END AS Comparison
    FROM t1 
    INNER JOIN t2 ON t1.key = t2.key
    """
    out7 = spark.sql(q7)
    out7.show()
    save_df_to_csv(out7, output_dir / "tags_per_movieVStags_per_user.csv")

    # Query 8: Users that tagged but did not Rate movies
    print("\n[8/13] Users that tagged but did not Rate movies")
    q8 = """
    SELECT DISTINCT t.userId
    FROM TAGS AS t
    LEFT JOIN RATINGS AS r ON t.movieId = r.movieId
    WHERE r.userId IS NULL
    """
    out8 = spark.sql(q8)
    out8.show(10)
    save_df_to_csv(out8, output_dir / "users_tagged_not_rate.csv")

    # Query 9: Ratings per user versus Ratings per Movie
    print("\n[9/13] Ratings per user versus Ratings per Movie")
    q9 = """
    WITH t1 AS (
        SELECT '1' AS key, round((sum(CASE WHEN rating IS NOT NULL THEN 1 ELSE 0 END) / count(DISTINCT userId)), 2) AS ratings_per_user
        FROM RATINGS
    ),
    t2 AS (
        SELECT '1' AS key, round((sum(CASE WHEN rating IS NOT NULL THEN 1 ELSE 0 END) / count(DISTINCT movieId)), 2) AS ratings_per_movie
        FROM RATINGS
    )
    SELECT t1.ratings_per_user, t2.ratings_per_movie
    FROM t1 
    INNER JOIN t2 ON t1.key = t2.key
    """
    out9 = spark.sql(q9)
    out9.show()
    save_df_to_csv(out9, output_dir / "ratings_per_userVSratings_per_movie.csv")

    # Query 10: Predominant Genre per rating level
    print("\n[10/13] Predominant Genre per rating level")
    q10 = """
    WITH t1 AS (
        SELECT r.rating, m.genres, count(*) AS counts,
               dense_rank() OVER (PARTITION BY r.rating ORDER BY count(*) DESC) AS ranker
        FROM RATINGS AS r
        LEFT JOIN MOVIES AS m ON r.movieId = m.movieId
        GROUP BY 1, 2
    )
    SELECT rating, genres AS most_frequent_genre 
    FROM t1 
    WHERE ranker = 1
    ORDER BY rating DESC
    """
    out10 = spark.sql(q10)
    out10.show(20)
    save_df_to_csv(out10, output_dir / "freq_genre_per_rating.csv")

    # Query 11: Predominant tag per genre
    print("\n[11/13] Predominant tag per genre")
    q11 = """
    WITH t1 AS (
        SELECT m.genres, t.tag, count(*) AS counts,
               dense_rank() OVER (PARTITION BY m.genres ORDER BY count(*) DESC) AS ranker
        FROM MOVIES AS m
        LEFT JOIN TAGS AS t ON t.movieId = m.movieId
        GROUP BY 1, 2
    )
    SELECT genres, tag AS most_frequent_tag 
    FROM t1 
    WHERE ranker = 1
    ORDER BY genres DESC
    """
    out11 = spark.sql(q11)
    out11.show(20)
    save_df_to_csv(out11, output_dir / "freq_tag_per_genre.csv")

    # Query 12: Top 10 popular movies (most users seen/rated it)
    print("\n[12/13] Top 10 popular movies")
    q12 = """
    WITH t1 AS (
        SELECT r.movieId, m.title, count(DISTINCT r.userId) AS counts,
               dense_rank() OVER (ORDER BY count(DISTINCT r.userId) DESC) AS ranker
        FROM RATINGS AS r
        LEFT JOIN MOVIES AS m ON r.movieId = m.movieId
        GROUP BY 1, 2
    )
    SELECT title, counts 
    FROM t1 
    WHERE ranker <= 10
    """
    out12 = spark.sql(q12)
    out12.show(20)
    save_df_to_csv(out12, output_dir / "popular_movies.csv")

    # Query 13: Top 10 movies in terms of avg rating (>30 users reviewed)
    print("\n[13/13] Top 10 movies in terms of avg rating (>30 users reviewed)")
    q13 = """
    WITH t1 AS (
        SELECT movieId, avg(rating) AS avg_rating,
               dense_rank() OVER (ORDER BY avg(rating) DESC) AS ranker
        FROM RATINGS
        GROUP BY 1
        HAVING count(DISTINCT userId) > 30
    )
    SELECT m.title, round(t1.avg_rating, 9) AS avg_rating, t1.ranker 
    FROM t1
    LEFT JOIN MOVIES AS m ON t1.movieId = m.movieId
    WHERE ranker <= 10
    """
    out13 = spark.sql(q13)
    out13.show(20)
    save_df_to_csv(out13, output_dir / "top_10_morethan30users.csv")

    print("\n========================================================")
    print("ALL 13 ANALYTICAL QUERIES COMPLETED SUCCESSFULLY!")
    print(f"Generated CSV outputs stored in: {output_dir}")
    print("========================================================")

    spark.stop()

if __name__ == "__main__":
    main()
