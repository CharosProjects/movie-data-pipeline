--------------------------------------------------------------------------------------------
--==========================================================================================
--  sql/20_build_gold.sql

-- Gold Layer: star schema ( dimentions + fact) and KPI views, build from silver schema
-- Rerunnable end-to-end
-- This script can rebuild Gold from Silver at any time
--==========================================================================================
--------------------------------------------------------------------------------------------


if not exists (select * from sys.schemas where name = 'gold')
begin
     exec ('create schema gold');
end
go



-----------------------------------------
--    gold.dim_language table
-----------------------------------------
drop table if exists gold.dim_language;

select distinct
	original_language as language_code
into gold.dim_language
from silver.movies
where original_language is not null;

alter table gold.dim_language add language_key int identity(1,1);
go




-----------------------------------------
--    gold.dim_genre table
-----------------------------------------
drop table if exists gold.dim_genre;

select 
	genre_id,
	genre_name
into gold.dim_genre
from silver.genres;

alter table gold.dim_genre add genre_key int identity(1,1);
go



-----------------------------------------
--    gold.dim_date table
-----------------------------------------
drop table if exists gold.dim_date;

select distinct
	convert(int,format(release_date,'yyyyMMdd')) as date_key,
	release_date as full_date,
	Year(release_date) as year,
	datepart(quarter,release_date) as quarter,
	month(release_date) as month,
	datename(month, release_date) as month_name
into gold.dim_date
from silver.movies
where release_date is not null;
go



-----------------------------------------
--    gold.dim_movie table
-----------------------------------------
drop table if exists gold.dim_movie;

select 
	movie_id,
	title,
	original_title,
	original_language,
	is_adult,
	overview_is_empty
into gold.dim_movie
from silver.movies;

alter table gold.dim_movie add movie_key int identity(1,1);
go




-----------------------------------------
--   gold.fact_movie table
-----------------------------------------
drop table if exists gold.fact_movie;

select
	dm.movie_key,
	dd.date_key,
	m.budget,
	m.revenue,
	m.revenue - m.budget as profit,
	cast((m.revenue - m.budget)as float) / nullif(m.budget, 0) as roi,
	runtime,
	vote_average,
	vote_count,
	popularity
into gold.fact_movie
from silver.movies as m
inner join gold.dim_movie dm on m.movie_id = dm.movie_id
left join gold.dim_date dd on convert(int, format(m.release_date, 'yyyyMMdd')) = dd.date_key;
go




-----------------------------------------
--    gold.bridge_movie_genre table
-----------------------------------------
drop table if exists gold.bridge_movie_genre;

select
	dm.movie_key,
	dg.genre_key
into gold.bridge_movie_genre
from silver.movie_genres as sg
inner join gold.dim_movie as dm on sg.movie_id = dm.movie_id
inner join gold.dim_genre as dg on sg.genre_id = dg.genre_id;
go




-----------------------------------------
--  VIEW gold.kpi_by_genre_year
-----------------------------------------

create or alter view gold.kpi_by_genre_year as
select 
	dg.genre_id,
	dg.genre_name,
	dd.year,
	round(avg(fm.vote_average),2 )as avg_rating,
	sum(fm.revenue) as total_revenue,
	count(distinct fm.movie_key) as movie_count
from gold.fact_movie as fm
inner join gold.bridge_movie_genre as bmg on fm.movie_key = bmg.movie_key
inner join gold.dim_genre as dg on bmg.genre_key = dg.genre_key
left join gold.dim_date as dd on fm.date_key = dd.date_key
group by dg.genre_id,dg.genre_name,dd.year;
go


-----------------------------------------
--  VIEW gold.kpi_studio_performance
-----------------------------------------

create or alter view gold.kpi_studio_performance as 
select 
	smc.company_name,
	sum( fm.revenue) as total_revenue,
	sum( fm.budget) as total_budget,
	sum( fm.profit) as total_profit,
	count( distinct fm.movie_key) as movie_count,
	round(avg(fm.vote_average),2) as avg_rating
from gold.fact_movie as fm
inner join gold.dim_movie as dm on fm.movie_key = dm.movie_key
inner join silver.movie_companies as smc on dm.movie_id = smc.movie_id
group by smc.company_name;
go



