"""
Spark Movie Analytics - Local Web UI Server
Provides a zero-dependency web interface and REST API to explore Big Data analytics.
Usage:
    python server.py
"""
import os
import sys
import csv
import json
import socket
import subprocess
import webbrowser
from pathlib import Path
from http.server import HTTPServer, SimpleHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

BASE_DIR = Path(__file__).resolve().parent
OUTPUT_DIR = BASE_DIR / "output"
WEB_DIR = BASE_DIR / "web"

QUERY_FILE_MAP = {
    1: "agg_Ratings.csv",
    2: "avg_monthly_Ratings.csv",
    3: "distribution_ratings.csv",
    4: "tagged_not_rated.csv",
    5: "rated_not_tagged.csv",
    6: "top_10_avgratings&count_ratings.csv",
    7: "tags_per_movieVStags_per_user.csv",
    8: "users_tagged_not_rate.csv",
    9: "ratings_per_userVSratings_per_movie.csv",
    10: "freq_genre_per_rating.csv",
    11: "freq_tag_per_genre.csv",
    12: "popular_movies.csv",
    13: "top_10_morethan30users.csv"
}

def read_csv_data(filename):
    file_path = OUTPUT_DIR / filename
    if not file_path.exists():
        return []
    with open(file_path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        return list(reader)

class MovieAnalyticsHandler(SimpleHTTPRequestHandler):
    def do_GET(self):
        parsed = urlparse(self.path)
        path = parsed.path

        if path in ("/", "/index.html"):
            index_path = WEB_DIR / "index.html"
            if index_path.exists():
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                with open(index_path, "rb") as f:
                    self.wfile.write(f.read())
                return
            else:
                self.send_error(404, "web/index.html not found")
                return

        file_in_web = WEB_DIR / path.lstrip("/")
        if file_in_web.exists() and file_in_web.is_file():
            content_type = "application/json" if file_in_web.suffix == ".json" else "text/plain"
            self.send_response(200)
            self.send_header("Content-Type", content_type)
            self.end_headers()
            with open(file_in_web, "rb") as f:
                self.wfile.write(f.read())
            return

        elif path == "/api/query":
            params = parse_qs(parsed.query)
            query_id = int(params.get("id", [1])[0])
            filename = QUERY_FILE_MAP.get(query_id)
            if not filename:
                self.send_json({"error": "Invalid query ID"}, status=400)
                return

            rows = read_csv_data(filename)
            self.send_json({
                "id": query_id,
                "file": filename,
                "count": len(rows),
                "rows": rows
            })
            return

        elif path == "/api/summary":
            summary = {
                "total_queries": 13,
                "output_dir": str(OUTPUT_DIR),
                "files_present": [name for name in QUERY_FILE_MAP.values() if (OUTPUT_DIR / name).exists()]
            }
            self.send_json(summary)
            return

        elif path == "/api/run":
            self.run_pipeline()
            return

        return super().do_GET()

    def do_POST(self):
        parsed = urlparse(self.path)
        if parsed.path == "/api/run":
            self.run_pipeline()
            return
        self.send_error(404)

    def run_pipeline(self):
        try:
            print("Running Spark Pipeline via run_analysis.py...")
            cmd = ["uv", "run", "--python", "3.11", "--with", "pyspark", "python", str(BASE_DIR / "run_analysis.py")]
            res = subprocess.run(cmd, capture_output=True, text=True, check=True)
            self.send_json({"status": "success", "message": "Pipeline completed successfully"})
        except Exception as e:
            self.send_json({"status": "error", "message": str(e)}, status=500)

    def send_json(self, data, status=200):
        body = json.dumps(data).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

def find_free_port(starting_port=8000):
    port = starting_port
    while port < 65535:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            if s.connect_ex(("127.0.0.1", port)) != 0:
                return port
            port += 1
    return starting_port

def main():
    port = find_free_port(8000)
    server_address = ("127.0.0.1", port)
    httpd = HTTPServer(server_address, MovieAnalyticsHandler)
    url = f"http://127.0.0.1:{port}"

    print("=" * 60)
    print(f"[Big Data Engine] Server running at:")
    print(f"-> {url}")
    print("=" * 60)
    print("Press Ctrl+C to stop the server.\n")

    # Open browser automatically if not in a headless CI
    try:
        webbrowser.open(url)
    except Exception:
        pass

    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping server...")
        httpd.server_close()

if __name__ == "__main__":
    main()
