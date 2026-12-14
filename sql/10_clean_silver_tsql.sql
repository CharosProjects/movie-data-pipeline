-----------------------------------------------------------
--=========================================================
-- sql/10_clean_silver_tsql.sql

-- build from bronze schema
-- Rerunnable end-to-end
-- This script can rebuild Silver from Bronze at any time
-----------------------------------------------------------
--=========================================================

if not exists (select * from sys.schemas where name = 'silver')
begin
     exec ('create schema silver')
end
go


----------------------------------------------------------------------------------------------------------------------------------
--  1. silver.movies table - one row per distinct movie merged across discover/trending/popular/movie_details, deduped, cleaned
----------------------------------------------------------------------------------------------------------------------------------

drop table if exists #all_sources;

select
    d.movie_id,
    d.title, 
    d.original_title,
    d.original_language,
    nullif(d.budget, 0) as budget,
    nullif(d.revenue, 0) as revenue,
    nullif(d.runtime, 0) as runtime,
    try_convert(date, nullif(d.release_date, '')) as release_date,
    d.vote_count,
    case when d.vote_count = 0 then null else d.vote_average end as vote_average,
    d.popularity,
    d.is_adult,
    case when nullif(ltrim(rtrim(d.overview)), '') is null then 1 else 0 end as overview_is_empty,
    'movie_details' as src,
    r.ingested_at
into #all_sources
from bronze.raw_movies r
cross apply openjson(r.payload)
with (
        movie_id varchar(20) '$.id',
        title nvarchar(300) '$.title',
        original_title nvarchar(300) '$.original_title',
        original_language varchar(10) '$.original_language',
        budget bigint '$.budget',
        revenue bigint '$.revenue',
        runtime int '$.runtime',
        release_date varchar(20) '$.release_date',
        vote_count INT '$.vote_count',
        vote_average float '$.vote_average',
        popularity float '$.popularity', 
        is_adult bit '$.adult',
        overview nvarchar(max) '$.overview'
) as d
where r.source_endpoint = 'movie_details';

insert into #all_sources
select
    m.movie_id,
    m.title,
    m.original_title,
    m.original_language,
    cast(null as bigint),
    cast(null as bigint),
    cast(null as int),
    try_convert(date,
    nullif(m.release_date, '')),
    m.vote_count,
    case when m.vote_count = 0 then null else m.vote_average end,
    m.popularity,
    m.is_adult,
    case when nullif(ltrim(rtrim(m.overview)), '') is null then 1 else 0 end,
    r.source_endpoint,
    r.ingested_at
from bronze.raw_movies r
cross apply openjson(r.payload, '$.results')
    with (
        movie_id varchar(20) '$.id', title nvarchar(300) '$.title',
        original_title nvarchar(300) '$.original_title',
        original_language varchar(10) '$.original_language',
        release_date varchar(20) '$.release_date',
        vote_count int '$.vote_count', vote_average float '$.vote_average',
        popularity float '$.popularity', is_adult bit '$.adult',
        overview nvarchar(max) '$.overview'
    ) as m
where r.source_endpoint IN ('discover', 'trending', 'popular');


--index the temp table
--the fix for slowdown
create index ix_temp_movie_id on #all_sources(movie_id);



drop table if exists silver.movies;

with ranked as (
 select *,
        row_number() over (partition by movie_id order by  (case when src = 'movie_details' then 1 else 0 end) desc,
        (case when budget is not null then 1 else 0 end) + (case when revenue is not null then 1 else 0 end)
     + (case when runtime is not null then 1 else 0 end) + (case when release_date is not null then 1 else 0 end)
     + (case when overview_is_empty = 0 then 1 else 0 end) desc, ingested_at desc
        ) as rn
 from #all_sources
)
select
    cast(movie_id as int) as movie_id,
    title, 
    original_title, 
    original_language,
    release_date,
    YEAR(release_date) as release_year,
    budget,
    revenue,
    runtime,
    vote_average,
    vote_count, 
    popularity,
    is_adult, 
    overview_is_empty,
    ingested_at
into silver.movies
from ranked
where rn = 1;

drop index if exists ix_silver_movies_movie_id on silver.movies;
create index ix_silver_movies_movie_id on silver.movies(movie_id);

drop table if exists #all_sources;
go

-----------------------------
--  2. silver.genres table
-----------------------------

drop table if exists silver.genres;

select 
    g.id as genre_id,
    g.name as genre_name
into silver.genres
from bronze.raw_movies
cross apply openjson(payload, '$.genres')
with(
    id int '$.id',
name nvarchar(100) '$.name') as g
where source_endpoint = 'genre_list';
go



---------------------------------
--  3. silver.movie_genres table
---------------------------------

drop table if exists silver.movie_genres;

select  distinct 
    cast(JSON_VALUE(payload,'$.id') as int ) as movie_id,
    g.id as genre_id
into silver.movie_genres
from bronze.raw_movies
cross apply openjson(payload, '$.genres')
with(
    id int '$.id'
) as g 
where source_endpoint= 'movie_details' 
and cast(JSON_VALUE(payload, '$.id') as int) 
in (select movie_id from silver.movies);
go





------------------------------------
--  4. silver.movie_companies table
------------------------------------

drop table if exists silver.movie_companies;

select distinct
    cast(JSON_VALUE(payload,'$.id')as int)movie_id,
    c.name as company_name
into silver.movie_companies
from bronze.raw_movies 
cross apply openjson (payload, '$.production_companies') 
with (
    name nvarchar(200) '$.name'
) as c
where source_endpoint= 'movie_details' and cast(JSON_VALUE(payload, '$.id') as int)
in (select movie_id from silver.movies);
go




-------------------------------
--  5. silver.movie_cast table
-------------------------------

drop table if exists silver.movie_cast

;with bronze_movies as (
select 
    raw_id,
    cast(JSON_VALUE(payload,'$.id') as int)as movie_id,
    payload
from bronze.raw_movies
where source_endpoint = 'movie_credits'
),
cast_rows as (
select
    bm.movie_id,
    p.name as person_name,
    'Cast' AS role_type,
    p.character as character_or_job,
    p.order_num as billing_order
from bronze_movies as bm
cross apply openjson(bm.payload, '$.cast')
with(
    name nvarchar(200) '$.name',
    character nvarchar(300) '$.character',
    order_num int '$.order'
) as p
WHERE p.order_num<5
),
director_rows as (
select 
    bm.movie_id,
    c.name as person_name,
    'Director' as role_type,
    c.job as character_or_job,
    Null as billing_order
from bronze_movies as bm
cross apply openjson(bm.payload, '$.crew')
with(
    name nvarchar(200) '$.name',
    job nvarchar(300) '$.job'
) as c
WHERE c.job='Director'
)
select distinct combined.*  into  silver.movie_cast from(
select * from cast_rows
union all
select * from director_rows
) combined
inner join silver.movies m on combined.movie_id=m.movie_id;
go