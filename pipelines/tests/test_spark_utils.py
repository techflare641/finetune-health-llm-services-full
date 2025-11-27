import pytest
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StringType, ArrayType, MapType, StructType

from pipelines.extract import dataset
from pipelines.extract.settings import settings

dataset.DATASET_METADATA


# https://discuss.elastic.co/t/issue-using-the-connector-from-pyspark-in-7-17-3/304084/3
@pytest.fixture()
def spark():
    return (
        SparkSession.builder.appName("S3 Access")
        .config("spark.elasticsearch.nodes", settings.elastic_host)
        .config("spark.elasticsearch.port", settings.elastic_port)
        .config("spark.elasticsearch.net.http.auth.user", settings.elastic_user)
        .config("spark.elasticsearch.net.http.auth.pass", settings.elastic_pass)
        .config(
            "spark.jars.packages",
            ",".join(
                [
                    "org.apache.hadoop:hadoop-aws:3.2.0",
                    "com.amazonaws:aws-java-sdk:1.11.375",
                    "org.elasticsearch:elasticsearch-hadoop:8.9.1",
                    'org.elasticsearch:elasticsearch-spark-3.1.2_2.12:8.5.2'
                ]
            ),
        )
        .config("spark.hadoop.fs.s3a.access.key", settings.aws_access_key_id)
        .config("spark.hadoop.fs.s3a.secret.key", settings.aws_secret_access_key)
        .config(
            "spark.hadoop.fs.s3a.session.token", settings.aws_session_token
        )  # Add this line for the session token
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config(
            "spark.hadoop.fs.s3a.endpoint", "s3.us-east-1.amazonaws.com"
        )  # Set the endpoint to match your region
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled", "true"
        )  # Use SSL for connections
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        .getOrCreate()
    )


def test_read_all_paths(spark):
    # Read all files from folder1 and folder2
    s3_path = f"s3a://{settings.docs_data_bucket}/{settings.medrxiv_s3}/*"
    bucket_rdd = spark.sparkContext.wholeTextFiles(s3_path)
    sample_rows = bucket_rdd.take(10)
    json_schema = StructType(
        [
            StructField("meta_info", StringType()),
            StructField(
                "article_splits", ArrayType(MapType(StringType(), StringType()))
            ),
        ]
    )

    # Parse the JSON content
    df_parsed = spark.createDataFrame(
        sample_rows, ["file_path", "file_content"]
    ).withColumn("json_content", F.from_json("file_content", json_schema))
    df_splits = (
        df_parsed.select("file_path", F.explode("json_content.article_splits"))
        .select(
            F.explode(
                F.arrays_zip(
                    F.map_keys("col"), F.map_values("col"), F.array("file_path")
                )
            )
        )
        .select("col.0", "col.1", "col.2")
        .withColumnRenamed(
            "0",
            "split_id",
        )
        .withColumnRenamed("1", "split_text")
        .withColumnRenamed("2", "file_path")
    )

    joined_df = df_splits.join(df_parsed, on="file_path", how="inner")
    # pipe.transform(joined_df).write('elastic')#.show()
