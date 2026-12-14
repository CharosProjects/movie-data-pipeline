import os
import json
import pandas as pd
import numpy as np
import pyodbc
from datetime import datetime, timezone
from dotenv import load_dotenv

load_dotenv()

BRONZE_DIR = "data/bronze"
SILVER_DIR = "data/silver"
os.makedirs(SILVER_DIR, exist_ok = True)

SQL_SCHEMA = 'silver_pandas'


#============================================
# Bronze Loading 
#============================================
def load_jsonl(filename: str) -> list[dict]:
    path = os.path.join(BRONZE_DIR, filename)
    records = []
    with open (path, "r", encoding="utf-8") as f:
        for line in f:
            records.append(json.loads(line))
    return records




#============================================
# silver.movies 
#============================================
def parse_movie_details(records: list[dict]) -> pd.DataFrame:
    rows = []
    for r in records:
        p = r['payload']
        rows.append({'movie_id':p.get('id'),
                 'title':p.get('title'),
                 'original_title': p.get('original_title'),
                 'original_language': p.get('original_language'),
                 'budget': p.get('budget'),
                 'revenue': p.get('revenue'),
                 'runtime':p.get('runtime'),
                 'release_date': p.get('release_date'),
                 'vote_count': p.get('vote_count'),
                 'vote_average': p.get('vote_average'),
                 'popularity': p.get('popularity'),
                 'is_adult': p.get('adult'),
                 'overview': p.get('overview'),
                 'src':'movie_details',
                 'ingested_at': r["ingested_at"],
                 })
    return pd.DataFrame(rows)



# making df to extract records and check other endpoints
def parse_list_endpoint (records: list[dict]) -> pd.DataFrame:
    rows = []
    for r in records:
        p = r['payload']
        for m in p.get('results', []):
            rows.append({
                 'movie_id':m.get('id'),
                 'title':m.get('title'),
                 'original_title':m.get('original_title'),
                 'original_language':m.get('original_language'),
                 'budget':None,
                 'revenue':None,
                 'runtime':None,
                 'release_date': m.get('release_date'),
                 'vote_count': m.get('vote_count'),
                 'vote_average': m.get('vote_average'),
                 'popularity': m.get('popularity'),
                 'is_adult': m.get('adult'),
                 'overview': m.get('overview'),
                 'src': r['source_endpoint'],
                 'ingested_at':r['ingested_at'],
                 })
    return pd.DataFrame(rows)


# building complete silver movies df without duplicates and rows with the most records 
def build_silver_movies() -> pd.DataFrame:
    details = parse_movie_details(load_jsonl('movie_details.jsonl'))
    discover = parse_list_endpoint(load_jsonl('discover.jsonl'))
    trending = parse_list_endpoint(load_jsonl('trending.jsonl'))
    popular = parse_list_endpoint(load_jsonl('popular.jsonl'))

    df = pd.concat([details, discover, trending, popular], ignore_index=True)

    # 0 -> NaN
    df[['budget','runtime','revenue']] = df[['budget','runtime','revenue']].replace(0,np.nan).astype('Int64')

    # dates -> real date, invalid/empty -> NaN
    df['release_date'] = pd.to_datetime(df['release_date'].str.strip(), errors ='coerce')
    df['release_year'] = df['release_date'].dt.year

    # text cleanup
    df['original_language'] = df['original_language'].str.strip()
    df['title'] = df['title'].str.strip()
    df['original_title'] = df['original_title'].str.strip()

    # overview flag
    df['overview'] = df['overview'].fillna('')
    df['overview_is_empty'] = (df['overview'].str.strip()=='').astype(int)

    # right types
    df['ingested_at']=pd.to_datetime(df['ingested_at'])
    df['movie_id'] = df['movie_id'].astype('Int64')
    df['is_adult'] = df['is_adult'].astype('boolean')

    # handling fake ratings
    df['vote_count'] = df['vote_count'].astype('Int64')
    df.loc[ df['vote_count'] == 0, 'vote_average'] = np.nan

    # dedup across sources: prefer movie details, then the most complete, then the most recent
    df['src_priority'] = (df['src'] == 'movie_details').astype(int)
    df['completeness'] = (df['budget'].notna().astype(int)
                            + df['revenue'].notna().astype(int)
                             + df['runtime'].notna().astype(int)
                             + df['release_date'].notna().astype(int)
                             + (df['overview_is_empty']==0).astype(int)) 

    df = df.sort_values(['movie_id','src_priority','completeness','ingested_at'],ascending=[True, False, False, False])  

    df = df.drop_duplicates(subset="movie_id", keep="first")

    cols = [ "movie_id", "title", "original_title", "original_language", "release_date", "release_year", "budget", "revenue", "runtime",
        "vote_average", "vote_count", "popularity", "is_adult", "overview_is_empty", "ingested_at",]
     
    return df[cols].reset_index(drop=True)




#============================================
# silver.genres
#============================================

def build_silver_genres() -> pd.DataFrame:
    records = load_jsonl('genre_list.jsonl')
    genres = records[0]['payload']['genres']
    df = pd.DataFrame(genres).rename(columns = {'id' : 'genre_id', 'name' : 'genre_name'})
    return df




#============================================
# silver.movie_genres
#============================================

def build_silver_movie_genres(valid_movie_ids: set) -> pd.DataFrame:
    records = load_jsonl('movie_details.jsonl')
    rows = []
    for r in records:
        p = r['payload']
        mid = p.get('id')
        if mid not in valid_movie_ids:
            continue
        for g in p.get('genres',[]):
            rows.append({'movie_id' : mid, 'genre_id' : g.get('id')})
    df = pd.DataFrame(rows).drop_duplicates()
    df["movie_id"] = df["movie_id"].astype("Int64")
    df["genre_id"] = df["genre_id"].astype("Int64")
    return df





#============================================
# silver.movie_companies
#============================================

def build_silver_movie_companies(valid_movie_ids:set) -> pd.DataFrame:
    records = load_jsonl('movie_details.jsonl')
    rows = []
    for r in records:
        p = r['payload']
        mid = p.get('id')
        if mid not in valid_movie_ids:
            continue
        for c in p.get('production_companies', []):
            rows.append({'movie_id': mid, 'company_name' : c.get('name')})
    df = pd.DataFrame(rows).drop_duplicates()
    df['movie_id'] = df['movie_id'].astype("Int64")
    return df





#============================================
# silver.movie_cast (top-5 cast + director)
#============================================

def build_silver_movie_cast(valid_movie_ids:set) -> pd.DataFrame:
    records = load_jsonl('movie_credits.jsonl')
    rows = []
    for r in records:
        p = r['payload']
        mid = p.get('id')
        if mid not in valid_movie_ids:
            continue
        for actor in p.get('cast', []):
            if actor.get('order') is not None and actor['order'] < 5:
                rows.append({'movie_id': mid, 
                             'person_name': actor.get('name'),
                             'role_type' : 'Cast', 
                             'character_or_job': actor.get('character'),
                             'billing_order': actor.get("order")})

        for crew in p.get('crew', []):
            if crew.get('job') == 'Director':
                rows.append({'movie_id': mid, 
                             'person_name': crew.get('name'),
                             'role_type' : 'Director',
                             'character_or_job' : crew.get('job'), 
                             'billing_order': None})
    df = pd.DataFrame(rows).drop_duplicates()
    df['movie_id'] = df['movie_id'].astype('Int64')
    return df




# ----------------------------------------------------------------------------
# SQL writing (silver_pandas schema, kept separate from silver.* T-SQL tables)
# ----------------------------------------------------------------------------

def get_sql_conn():
    return pyodbc.connect(os.environ['SQLSERVER_CONN'])




def ensure_schema(conn):
    cur = conn.cursor()
    cur.execute(f""" if not exists (select * from sys.schemas where name = '{SQL_SCHEMA}')
                     begin
                          exec ('create schema {SQL_SCHEMA}')
                     end """)
    conn.commit()




def write_df_to_sql(conn, df: pd.DataFrame, table_name: str):
    cur = conn.cursor()
    full_table = f"{SQL_SCHEMA}.{table_name}"
    cur.execute(f"DROP TABLE IF EXISTS {full_table}")
    conn.commit()

    type_map = {
        "int64": "BIGINT", "Int64": "BIGINT",
        "int32": "INT", "Int32": "INT",
        "float64": "FLOAT",
        "object": "NVARCHAR(MAX)",
        "bool": "BIT", "boolean": "BIT",
        "datetime64[ns]": "DATETIME2",
        "datetime64[us]": "DATETIME2",
        "datetime64[ns, UTC]": "DATETIME2",
        "datetime64[us, UTC]": "DATETIME2",
    }

    
    RIGHT_SIZED = {
        "budget": "BIGINT",       
        "revenue": "BIGINT",      
        "movie_id": "INT",        
        "runtime": "INT",         
        "vote_count": "INT",      
        "overview_is_empty": "INT",
        "release_year": "INT",
    }

    col_defs = []
    for col, dtype in df.dtypes.items():
        if col == "release_date":
            sql_type = "DATE"
        elif col in RIGHT_SIZED:
            sql_type = RIGHT_SIZED[col]
        elif str(dtype).startswith("datetime64"):
            sql_type = "DATETIME2"   # catches ANY timezone/precision variant
        else:
            sql_type = type_map.get(str(dtype), "NVARCHAR(MAX)")
        col_defs.append(f"[{col}] {sql_type}")
    cur.execute(f"CREATE TABLE {full_table} ({', '.join(col_defs)})")
    conn.commit()

    # strip timezone info before inserting 
    df = df.copy()
    for col in df.columns:
        if str(df[col].dtype).startswith("datetime64") and getattr(df[col].dt, "tz", None) is not None:
            df[col] = df[col].dt.tz_localize(None)

    placeholders = ", ".join(["?"] * len(df.columns))
    insert_sql = f"INSERT INTO {full_table} ({', '.join(df.columns)}) VALUES ({placeholders})"

    data = df.astype(object).where(pd.notnull(df), None).values.tolist()
    cur.fast_executemany = True
    cur.executemany(insert_sql, data)
    conn.commit()
    print(f"  wrote {len(df)} rows -> {full_table}")



#============================================
# main
#============================================

def main():
    print('Building silver.movies...')
    movies = build_silver_movies()
    valid_ids = set(movies['movie_id'].dropna().astype(int))
    print(f"{len(movies)} movies")

    print('Building silver.genres...')
    genres = build_silver_genres()
    print(f"{len(genres)} genres")

    print('Building silver.movie_genres...')
    movie_genres = build_silver_movie_genres(valid_ids)
    print(f' {len(movie_genres)} rows')

    print('Building silver.movie_companies...')
    movie_companies = build_silver_movie_companies(valid_ids)
    print(f' {len(movie_companies)} rows')


    print('Building silver.movie_cast...')
    movie_cast = build_silver_movie_cast(valid_ids)
    print(f' {len(movie_cast)} rows')


    print('\nWriting CSVs to data/silver/...')
    movies.to_csv(f"{SILVER_DIR}/movies.csv", index=False)
    genres.to_csv(f"{SILVER_DIR}/genres.csv", index=False)
    movie_genres.to_csv(f"{SILVER_DIR}/movie_genres.csv", index=False)
    movie_companies.to_csv(f"{SILVER_DIR}/movie_companies.csv", index=False)
    movie_cast.to_csv(f"{SILVER_DIR}/movie_cast.csv", index=False)


    print('\nWriting to SQL Server (silver_pandas schema) ...')
    conn = get_sql_conn()
    ensure_schema(conn)
    write_df_to_sql(conn, movies, 'movies')
    write_df_to_sql(conn, genres, 'genres')
    write_df_to_sql(conn, movie_genres, 'movie_genres')
    write_df_to_sql(conn, movie_companies, 'movie_companies')
    write_df_to_sql(conn, movie_cast, 'movie_cast')
    conn.close()

    print('\nPandas Silver build complete.')


if __name__ == '__main__':
    main()


















    




 