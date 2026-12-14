--=============================================================================================================================
--–––––––––––––––––––––––––––––––––--------------------------------------------------------------------------------------------
-- sql/00_create_bronze.sql 

-- bronze setup: database, schema and raw landing table
-- this script can be re-run safely and guarded with existence check (without erroring or deleting objects that already exist)
--–––––––––––––––––––––––––––––––––--------------------------------------------------------------------------------------------
--=============================================================================================================================


if db_id('movies') is null
begin
     create database movies;
end
go

use movies;
go

if not exists (select * from sys.schemas where name = 'bronze')
begin
     exec('create schema bronze');
end
go


if object_id('bronze.raw_movies', 'U') is null
begin
    create table bronze.raw_movies (
        raw_id         BIGINT IDENTITY PRIMARY KEY,
        movie_id       INT          NULL,
        source_endpoint VARCHAR(50) NOT NULL,
        ingested_at    DATETIME2    NOT NULL,
        payload        NVARCHAR(MAX) NOT NULL   -- the raw JSON, verbatim
    );
end
go







