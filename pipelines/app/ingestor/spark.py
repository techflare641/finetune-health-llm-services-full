from helpers.logs import logger
from helpers.settings import settings as BaseSettings
from pyspark.sql import SparkSession


def get_saprk_configs(settings):
    spark_nlp_version = "5.5.3"
    spark_configs = {
        "spark.driver.memory": settings.spark_driver_memory,
        "spark.jars.packages": ",".join(
            [
                "org.apache.hadoop:hadoop-aws:3.2.0",
                "org.elasticsearch:elasticsearch-spark-30_2.12:8.9.1",
            ]
        ),
        "spark.local.dir": settings.spark_temp_directory,
        "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
        "spark.default.parallelism": settings.spark_partition_size,
        "spark.sql.files.maxPartitionBytes": settings.spark_max_partition_size,
        "spark.sql.sources.parallelPartitionDiscovery.parallelism": settings.spark_partition_size,
        "spark.sql.sources.parallelPartitionDiscovery.threshold": 1000,
        "spark.hadoop.dfs.namenode.no.decommission.nodes": "*",
        "spark.hadoop.dfs.namenode.no.decommission.nodes.limit": 0,
        "spark.kryoserializer.buffer.max": "2000M",
        "spark.driver.maxResultSize": "2000M",
        "spark.sql.files.ignoreCorruptFiles": "true",
        "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "true",
        "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        "fs.s3a.threads.max": settings.spark_partition_size,
        "fs.s3a.connection.maximum": settings.spark_partition_size,
        "es.nodes.wan.only": "true",
        "es.nodes": settings.elastic_host,
        "es.port": settings.elastic_port,
        "es.net.ssl": settings.elastic_use_ssl,
        "es.write.rest.error.handlers": "es",
        "es.write.rest.error.handler.es.client.resource": settings.es_write_error_index_name,
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.localShuffleReader.enabled": "true",
    }

    if settings.aws_access_key_id:
        spark_configs.update(
            {
                "spark.hadoop.fs.s3a.access.key": settings.aws_access_key_id,
                "spark.hadoop.fs.s3a.secret.key": settings.aws_secret_access_key,
            }
        )

    if settings.aws_session_token:
        spark_configs.update(
            {
                "spark.hadoop.fs.s3a.session.token": settings.aws_session_token,
                "spark.hadoop.fs.s3a.aws.credentials.provider": "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
            }
        )

    if settings.elastic_user:
        spark_configs.update(
            {
                "es.net.http.auth.user": settings.elastic_user,
                "es.net.http.auth.pass": settings.elastic_pass,
            }
        )

    if settings.elastic_use_ssl:
        if settings.elastic_cert_path:
            spark_configs.update(
                {
                    "es.net.ssl.keystore.location": settings.elastic_cert_path,
                }
            )
        if settings.elastic_cert_allow_self_sign:
            spark_configs.update(
                {
                    "es.net.ssl.cert.allow.self.signed": settings.elastic_cert_allow_self_sign,
                }
            )

    logger.debug(
        f"Spark configs: memory={spark_configs['spark.driver.memory']}, load_batch_size={settings.load_batch_size}, spark_nlp_version={spark_nlp_version}"
    )

    return spark_configs


def get_spark_session(configs=None, settings=None):
    if not settings:
        settings = BaseSettings
    if settings.on_emr:
        spark_builder = SparkSession.builder.appName("JSL ChatBot ingestor")
    else:
        spark_builder = SparkSession.builder.master(settings.spark_master).appName(
            "JSL ChatBot ingestor"
        )

    if not settings:
        settings = BaseSettings
    spark_configs = get_saprk_configs(settings=settings)
    if configs:
        spark_configs.update(configs)

    for key, val in spark_configs.items():
        spark_builder.config(key, val)

    spark = spark_builder.getOrCreate()
    spark.sparkContext.setLogLevel(settings.spark_log_level)

    return spark
