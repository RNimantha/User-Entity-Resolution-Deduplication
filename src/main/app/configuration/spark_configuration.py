import os
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType

from src.main.app.utils.logger_util import get_logger


class SparkConfiguration:

    def __init__(self, env):
        self.__spark = None
        self.__azure_account_key = env['azure']['storage']['accountKey']
        self.__azure_account_name = env['azure']['storage']['accountName']
        self.__resource_path = os.path.abspath(__file__ + "/../../../resources/assets/jars/")
        self.create_session()

    def create_session(self):
        # Create a Spark session
        builder = (SparkSession.builder.appName("ClientDataCleaning")
                   .config("spark.databricks.delta.schema.autoMerge.enabled", True)
                   .config("spark.databricks.delta.replaceWhere.constraintCheck.enabled", False)
                   .config("spark.databricks.delta.replaceWhere.dataColumns.enabled", False)
                   .config("spark.sql.adaptive.enabled", "false")
                   .config("spark.sql.optimizer.dynamicPartitionPruning.enabled", True)
                   .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
                   .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
                   .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
                   .config('spark.sql.parquet.int96RebaseModeInWrite', 'LEGACY')
                   .config(self.__azure_account_name, self.__azure_account_key)
                   .config("spark.driver.extraClassPath", self.__resource_path + "/*")
                   .config("spark.jars", self.__resource_path + "/scala-udf-similarity-0.0.9.jar")
                   .config("spark.executor.extraClassPath", self.__resource_path + "/*")
                   .config("spark.sql.caseSensitive", "true")
                   .config('spark.sql.execution.arrow.pyspark.fallback.enabled', True)
                   .config("spark.databricks.delta.schema.autoMerge.enabled", "true")
                   .config("spark.databricks.delta.constraints.allowUnenforcedNotNull.enabled", "true")
                   .config("spark.sql.shuffle.partitions", "16")
                   .config("spark.streaming.receiver.WriteAheadLog.enable", "true")
                   .config("spark.databricks.delta.checkLatestSchemaOnRead", False)
                   .config('spark.sparkContext.setCheckpointDir', 'graphframes_tempdir/')
                   .config("spark.streaming.driver.writeAheadLog.closeFileAfterWrite", "true")
                   .config("spark.streaming.receiver.writeAheadLog.closeFileAfterWrite", "true")
                   )

        spark = configure_spark_with_delta_pip(builder).getOrCreate()
        # Register the Java UDF functions
        spark.udf.registerJavaFunction('jaro_winkler_sim', 'uk.gov.moj.dash.linkage.JaroWinklerSimilarity',
                                       DoubleType())
        spark.udf.registerJavaFunction('cosine_dist', 'uk.gov.moj.dash.linkage.CosineDistance', DoubleType())
        spark.udf.registerJavaFunction('d_metaphone', 'uk.gov.moj.dash.linkage.DoubleMetaphone', StringType())
        spark.udf.registerJavaFunction('q_gram_tokeniser', 'uk.gov.moj.dash.linkage.QgramTokeniser', StringType())
        self.__spark = spark

    def spark_session(self):
        return self.__spark
