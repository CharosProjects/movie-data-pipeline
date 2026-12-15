import os
import requests
from dotenv import load_dotenv
import json
import pyodbc
import time
from datetime import datetime, timezone



load_dotenv()  # reads  .env file
TMDB_KEY= os.environ["TMDB_API_KEY"]
BASE_URL= "https://api.themoviedb.org/3" 



# auth=automatically, helper to call TMDB API endpoints, respects when error or wait retries
def tmdb_get(path:str, params:dict=None, max_retries: int=5)->dict:
    params=dict(params or {})
    params['api_key']=TMDB_KEY

    for attempt in range(max_retries):
        try:
            resp=requests.get(f"{BASE_URL}{path}", params=params, timeout=15)
        except requests.exceptions.RequestException as e:
            wait = 2 ** attempt
            print(f"[connection error] {path}: {e} — retrying in {wait}s (attempt {attempt+1})")
            time.sleep(wait)
            continue

        if resp.status_code==429:
            wait=int(resp.headers.get("Retry-After",2))
            print(f"[429] rate limited on {path}, sleeping {wait}s ( attemp {attempt+1})")
            time.sleep(wait)
            continue

        if 500 <= resp.status_code < 600:
            wait=2 ** attempt
            print(f"[{resp.status_code}] server error on {path}, backing off {wait}s")
            time.sleep(wait)
            continue

        resp.raise_for_status()
        time.sleep(0.05)
        return resp.json()

    raise RuntimeError(f"Failed {path} after {max_retries} retries")



def now_utc() -> str:
    return datetime.now(timezone.utc).isoformat()





os.makedirs("data/bronze", exist_ok=True)

def land_to_file(endpoint_name:str, movie_id, payload: dict):
    record={"movie_id": movie_id,
            "source_endpoint":endpoint_name,
            "ingested_at":now_utc(),
            "payload":payload,}
    
    with open(f"data/bronze/{endpoint_name}.jsonl","a") as f:
        f.write(json.dumps(record)+"\n")



def get_sql_conn():
    return pyodbc.connect(os.environ["SQLSERVER_CONN"])



def land_to_sql(conn, endpoint_name: str, movie_id, payload: dict):
    cur=conn.cursor()
    cur.execute(""" insert into bronze.raw_movies (movie_id, source_endpoint, ingested_at, payload) values (?,?,?,?)""", movie_id,endpoint_name,datetime.now(timezone.utc),json.dumps(payload),)
    conn.commit()



def land(conn, endpoint_name: str, movie_id, payload: dict):
    land_to_file(endpoint_name,movie_id,payload)
    land_to_sql(conn,endpoint_name,movie_id,payload)



def ingest_genres(conn):
    print("Ingesting genre list ...")
    data = tmdb_get('/genre/movie/list')
    land(conn, "genre_list", None, data)
    print(f"Got {len(data['genres'])} genres")





def ingest_discover(conn, years=range(2018,2024), pages_per_year=10):
    seen_ids=set()
    print("Ingesting/discover/movie...")
    for year in years:
        for page in range(1, pages_per_year + 1):
            data = tmdb_get("/discover/movie",{"primary_release_year":year, "page":page, "sort_by":"popularity.desc",})
            land(conn,"discover", None, data)
            for m in data["results"]:
                seen_ids.add(m["id"])
            print(f"{year} page {page}/{pages_per_year} -> {len(data['results'])} results")
            if page >= data.get("total_pages", 1):
                break
    print(f"Discover done. {len(seen_ids)} distinct movie ids so far.")
    return seen_ids




def ingest_overlapping(conn, endpoint:str, source_name:str, pages=10):
    print(f" Ingesting {endpoint}...")
    all_ids=set()
    for page in range (1, pages+1):
        data=tmdb_get(endpoint,{"page":page})
        land(conn, source_name, None, data)
        for m in data["results"]:
            all_ids.add(m["id"])
        print(f"page {page}/{pages} -> {len(data['results'])} results")
    return all_ids




def ingest_movie_details_and_credits(conn, movie_ids):
    total = len(movie_ids)
    print(f"Ingesting details + credits for {total} movies...")
    for i, mid in enumerate(sorted(movie_ids), start=1):
        details=tmdb_get(f"/movie/{mid}")
        land(conn, "movie_details", mid, details)

        credits = tmdb_get(f"/movie/{mid}/credits")
        land(conn, "movie_credits", mid, credits)

        if i % 50 == 0 or i == total:
            print(f" {i}/{total} movies done")




def main():
    conn= get_sql_conn()

    ingest_genres(conn)
    discover_ids = ingest_discover(conn)
    trending_ids = ingest_overlapping (conn, "/trending/movie/week", "trending", pages=10)
    popular_ids = ingest_overlapping(conn,"/movie/popular", "popular", pages=10)

    all_ids = discover_ids|trending_ids|popular_ids
    print(f"\nTotal distinct movie ids across all sources: {len(all_ids)}")

    ingest_movie_details_and_credits(conn, all_ids)

    conn.close()
    print("\nBronze ingestion complete")

if __name__== "__main__":
    main()











