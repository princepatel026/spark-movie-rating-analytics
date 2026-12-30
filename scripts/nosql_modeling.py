"""
Unit 2: NoSQL Data Modeling & Document Export
Converts relational/CSV datasets into:
1. MongoDB Document Store Model (JSON documents with embedded tags & rating stats)
2. Apache HBase Column-Family Schema (RowKey: movieId, CF: info, stats, tags)
"""
import os
import csv
import json
from pathlib import Path
from collections import defaultdict

BASE_DIR = Path(__file__).resolve().parent.parent

def generate_nosql_models():
    movies_file = BASE_DIR / "movies.csv"
    ratings_file = BASE_DIR / "ratings.csv"
    tags_file = BASE_DIR / "tags.csv"
    output_dir = BASE_DIR / "output"
    output_dir.mkdir(parents=True, exist_ok=True)

    # 1. Load data
    movies = {}
    with open(movies_file, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            movies[r["movieId"]] = {
                "_id": int(r["movieId"]),
                "title": r["title"],
                "genres": r["genres"].split("|") if r["genres"] else [],
                "tags": [],
                "rating_stats": {"count": 0, "avg_rating": 0.0}
            }

    # Load tags into document
    with open(tags_file, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            mid = r["movieId"]
            if mid in movies and r["tag"]:
                movies[mid]["tags"].append({
                    "userId": int(r["userId"]),
                    "tag": r["tag"],
                    "timestamp": int(r["timestamp"])
                })

    # Compute rating stats
    rating_sums = defaultdict(float)
    rating_counts = defaultdict(int)
    with open(ratings_file, "r", encoding="utf-8") as f:
        for r in csv.DictReader(f):
            mid = r["movieId"]
            rating_sums[mid] += float(r["rating"])
            rating_counts[mid] += 1

    for mid, m in movies.items():
        if rating_counts[mid] > 0:
            m["rating_stats"]["count"] = rating_counts[mid]
            m["rating_stats"]["avg_rating"] = round(rating_sums[mid] / rating_counts[mid], 2)

    # Export MongoDB Document sample
    sample_docs = list(movies.values())[:25]
    mongo_out = output_dir / "nosql_mongodb_documents.json"
    with open(mongo_out, "w", encoding="utf-8") as f:
        json.dump(sample_docs, f, indent=2)
    print(f"[NoSQL Unit 2] Exported MongoDB document model to {mongo_out}")

    # Generate HBase Schema script
    hbase_out = BASE_DIR / "scripts" / "hbase_setup.sh"
    with open(hbase_out, "w", encoding="utf-8") as f:
        f.write("#!/bin/bash\n")
        f.write("# Apache HBase Table Definition & Column Families\n")
        f.write("# Unit 2 & 4: HBase Schema Design\n\n")
        f.write("hbase shell <<EOF\n")
        f.write("create 'movies_catalog', \n")
        f.write("  {NAME => 'info', VERSIONS => 1}, \n")
        f.write("  {NAME => 'stats', VERSIONS => 3}, \n")
        f.write("  {NAME => 'tags', VERSIONS => 10}\n\n")
        f.write("# Sample Put Commands:\n")
        for doc in sample_docs[:3]:
            mid = doc["_id"]
            title_clean = doc['title'].replace("'", "")
            f.write(f"put 'movies_catalog', '{mid}', 'info:title', '{title_clean}'\n")
            f.write(f"put 'movies_catalog', '{mid}', 'stats:avg_rating', '{doc['rating_stats']['avg_rating']}'\n")
            f.write(f"put 'movies_catalog', '{mid}', 'stats:review_count', '{doc['rating_stats']['count']}'\n")
        f.write("EOF\n")
    print(f"[NoSQL Unit 2] Generated HBase schema definition to {hbase_out}")

if __name__ == "__main__":
    generate_nosql_models()
