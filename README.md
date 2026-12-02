# AWS Glue ETL Pipeline (Spotify Data)

Serverless ETL pipeline on AWS that moves raw Spotify data from an S3 staging layer to an S3 data warehouse layer and makes it queryable with SQL.

## Architecture
S3 (staging) -> AWS Glue Visual ETL -> S3 (data warehouse, Parquet) -> Glue Crawler -> Glue Data Catalog -> Amazon Athena

## AWS Services
S3, AWS Glue (Visual ETL), Glue Crawler, Glue Data Catalog, Amazon Athena, IAM, CloudWatch

## What the Glue job does
1. Reads albums, artists and track CSVs from S3 staging
2. Joins album.artist_id = artist.id, then joins tracks on track_id
3. Drops duplicate/unneeded fields
4. Writes Snappy-compressed Parquet to the data warehouse folder

## Repo structure
- glue_script/aws-glue-script.py : Glue job script
- data/sample/ : 100-row samples of the input CSVs (full files excluded due to size)

## How to run
1. Upload the CSVs to s3://<your-bucket>/staging/
2. Create an IAM role for Glue (AWSGlueServiceRole + S3 access)
3. Create the Glue job with the script and run it
4. Run a Glue Crawler on the data warehouse folder
5. Query the table in Athena (set an S3 location for query results)
