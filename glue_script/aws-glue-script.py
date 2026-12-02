import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job
from awsgluedq.transforms import EvaluateDataQuality

args = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)

# Default ruleset used by all target nodes with data quality enabled
DEFAULT_DATA_QUALITY_RULESET = """
    Rules = [
        ColumnCount > 0
    ]
"""

# Script generated for node tracks
tracks_node1795549504671 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://project-spotifyyy-sid/staging/track.csv"], "recurse": True}, transformation_ctx="tracks_node1795549504671")

# Script generated for node album
album_node1795549503503 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://project-spotifyyy-sid/staging/albums.csv"], "recurse": True}, transformation_ctx="album_node1795549503503")

# Script generated for node artist
artist_node1795549483020 = glueContext.create_dynamic_frame.from_options(format_options={"quoteChar": "\"", "withHeader": True, "separator": ",", "optimizePerformance": False}, connection_type="s3", format="csv", connection_options={"paths": ["s3://project-spotifyyy-sid/staging/artists.csv"], "recurse": True}, transformation_ctx="artist_node1795549483020")

# Script generated for node Join Album & Artist
JoinAlbumArtist_node1795802798082 = Join.apply(frame1=album_node1795549503503, frame2=artist_node1795549483020, keys1=["artist_id"], keys2=["id"], transformation_ctx="JoinAlbumArtist_node1795802798082")

# Script generated for node Join with tracks
Joinwithtracks_node1795803911541 = Join.apply(frame1=tracks_node1795549504671, frame2=JoinAlbumArtist_node1795802798082, keys1=["track_id"], keys2=["track_id"], transformation_ctx="Joinwithtracks_node1795803911541")

# Script generated for node Drop Fields
DropFields_node1795805131138 = DropFields.apply(frame=Joinwithtracks_node1795803911541, paths=["`.track_id`", "id"], transformation_ctx="DropFields_node1795805131138")

# Script generated for node Destination
EvaluateDataQuality().process_rows(frame=DropFields_node1795805131138, ruleset=DEFAULT_DATA_QUALITY_RULESET, publishing_options={"dataQualityEvaluationContext": "EvaluateDataQuality_node1795802357392", "enableDataQualityResultsPublishing": True}, additional_options={"dataQualityResultsPublishing.strategy": "BEST_EFFORT", "observations.scope": "ALL"})
Destination_node1795805272989 = glueContext.write_dynamic_frame.from_options(frame=DropFields_node1795805131138, connection_type="s3", format="glueparquet", connection_options={"path": "s3://project-spotifyyy-sid/datawarehouse/", "partitionKeys": []}, format_options={"compression": "snappy"}, transformation_ctx="Destination_node1795805272989")

job.commit()