-- ==============================================================================
-- Syllabus Unit 4: Apache Pig Architecture & Pig Latin Relational Operators
-- ==============================================================================

-- 1. Load Data from HDFS
raw_movies = LOAD '/tmp/spark_movie/movies.csv' USING PigStorage(',') 
             AS (movieId:int, title:chararray, genres:chararray);

raw_ratings = LOAD '/tmp/spark_movie/ratings.csv' USING PigStorage(',') 
              AS (userId:int, movieId:int, rating:float, timestamp:long);

-- Filter headers
movies_clean = FILTER raw_movies BY movieId IS NOT NULL;
ratings_clean = FILTER raw_ratings BY userId IS NOT NULL;

-- 2. Relational Transformations: Grouping & Aggregating
ratings_by_movie = GROUP ratings_clean BY movieId;

movie_stats = FOREACH ratings_by_movie GENERATE 
    group AS movieId, 
    COUNT(ratings_clean.rating) AS total_reviews, 
    AVG(ratings_clean.rating) AS avg_rating;

-- Filter movies with more than 30 reviews
popular_stats = FILTER movie_stats BY total_reviews > 30;

-- 3. Join with Movies dataset
joined_movies = JOIN popular_stats BY movieId, movies_clean BY movieId;

-- Sort by highest average rating
sorted_movies = ORDER joined_movies BY popular_stats::avg_rating DESC;

-- Project top results
top_movies = FOREACH sorted_movies GENERATE 
    movies_clean::title AS title, 
    popular_stats::avg_rating AS avg_score, 
    popular_stats::total_reviews AS reviews;

-- Store back to HDFS
STORE top_movies INTO '/tmp/output_data/spark_movie/pig_top_movies' USING PigStorage(',');
