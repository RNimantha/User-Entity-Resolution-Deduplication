import pyspark.sql.functions as f
from pyspark.context import SparkConf, SparkContext
from pyspark.sql import SparkSession
from src.main.app.dao.datalake_dao import DatalakeDao
from src.main.app.service.merge_records_service import MergeRecords
from src.main.app.utils.logger_util import get_logger
from functools import reduce
from operator import and_
from datetime import datetime

# new er
from src.main.app.service.new_er.data_preprocessing import Preprocessing
from src.main.app.service.new_er.deepencoder import TextAutoencoder
from src.main.app.service.new_er.minmash_blocking import MinHashLSHBlocker
from src.main.app.service.new_er.deepsementicmatch import DeepSemanticMatcher
from src.main.app.service.new_er.deduplication import SparkDeduplicator
from src.main.app.model.common_model import CommonModel


class EntityResolutionProcess:

    def __init__(self, env, spark, brand):
        self.env = env
        self.spark = spark
        self.__logger = get_logger('Entity Resolution')
        self.__azure_account_key = env['azure']['storage']['accountKey']
        self.__azure_account_name = env['azure']['storage']['accountName']
        self.__brand = brand
        self.__pre_processing = Preprocessing(self.env, self.spark)
        self.__common_model = CommonModel()

        graph_path = env['storage']['src']['deltaPath']['graph_path']
        output_path = env['storage']['src']['deltaPath']['output_path']
        data_path = env['storage']['src']['deltaPath']['data_path']
        metadata_path = env['storage']['src']['deltaPath']['metadata_path']
        entity_res_path = env['storage']['src']['deltaPath']['entity_resolution_path']

        datalake_dao = DatalakeDao(self.env, self.spark, self.__logger)
        self.__output_path = datalake_dao.get_data_path(self.__brand, output_path, data_path)
        self.__entity_res_meta_path = datalake_dao.get_data_path(self.__brand, entity_res_path, metadata_path)

    def entity_resolution_process(self, checkpoint_directory, client_data):

        try:
            self.__logger.info("%s: START READING PRE ER PATH DATA ", self.__brand)
            client_data = client_data.dropDuplicates()
            client_data = client_data.replace('', None)
            client_data = client_data.replace('None', None)
            client_data = client_data.replace('default_value', None)
            client_data.cache()
            self.__logger.info(f'client count line 56 {client_data.count()}')
            self.__logger.info("%s: END READING PRE ER PATH DATA ", self.__brand)

            timestamp_threshold_new = client_data.agg({"UPDATED_TIMESTAMP": "max"}).collect()[0][0]

            # spark configuration for context
            conf = SparkConf()
            sc = SparkContext.getOrCreate(conf=conf)
            spark_session = SparkSession(sc)
            spark_session._jsc.hadoopConfiguration().set(self.__azure_account_name,
                                                         self.__azure_account_key)
            # sc.setCheckpointDir(checkpoint_directory)

            new_data = None
            merge_df = None
            candidate_pair = None
            embedding = None
            final_matches = None

            # Checking Null Columns
            null_columns = self.__common_model.check_null_columns()
            null_condition = reduce(and_, [f.col(c).isNull() for c in null_columns])

            null_client_data = client_data.filter(null_condition)
            print('null_client_data', null_client_data.count())
            non_null_client_data = client_data.filter(~null_condition)
            print('non_null_client_data', non_null_client_data.count())

            try:
                self.__logger.info("%s: START process_data FUNCTION ", self.__brand)
                new_data = self.__pre_processing.data_preprocess(non_null_client_data)
            except Exception as error:
                self.__logger.error('process_data FUNCTION Failed', error)
            new_data.cache()
            self.__logger.info("%s: END process_data FUNCTION ", self.__brand)
            new_data_count = new_data.count()
            self.__logger.info(f'client count line 86 {new_data_count}')

            if new_data.count() > 0:
                try:
                    self.__logger.info('starting auto encoding')
                    embedding = TextAutoencoder(new_data_count).process_text(new_data)
                except Exception as e:
                    self.__logger.error('auto encoding failed', e)

                try:
                    self.__logger.info('starting min-mash records')
                    candidate_pair = MinHashLSHBlocker().block(new_data)

                    self.__logger.info('min mash records processed')
                except Exception as e:
                    self.__logger.error('min mash records processing failed', e)

                try:
                    self.__logger.info('starting semantic matching records')
                    final_matches = DeepSemanticMatcher(new_data).match(embedding, candidate_pair)

                    self.__logger.info('ending semantic matching records')
                except Exception as e:
                    self.__logger.error('semantic matching records processing failed', e)

                try:
                    self.__logger.info('starting deduplication records')
                    final_df = SparkDeduplicator(self.spark, non_null_client_data, final_matches).run()
                    merge_df = final_df.unionByName(null_client_data, allowMissingColumns=True)
                    print('mergr_df_count', merge_df.count())

                    self.__logger.info('ending deduplication records')
                except Exception as e:
                    self.__logger.error('deduplication records processing failed', e)

                try:

                    self.__logger.info("%s: START merge_records FUNCTION ", self.__brand)

                    MergeRecords(self.env, self.spark).merge_records(merge_df,
                                                                     self.__output_path,
                                                                     self.__brand)
                    self.__logger.info("%s: END merge_records FUNCTION ", self.__brand)
                except Exception as error:
                    self.__logger.error(' dedup_new_brand FUNCTION ERROR', error)
                    raise

                if isinstance(timestamp_threshold_new, str):
                    try:
                        timestamp_threshold_new = datetime.strptime(timestamp_threshold_new, "%Y-%m-%d %H:%M:%S.%f")
                    except ValueError:

                        self.__logger.error("Timestamp format does not match. Conversion failed.")
                        timestamp_threshold_new = None

                try:
                    self.__logger.info('saving meta data started')

                    if timestamp_threshold_new:
                        metadata_df = self.spark.createDataFrame([{"Function": "EntityResolution",
                                                                   "TIMESTAMP_LOOK_UP": timestamp_threshold_new.strftime(
                                                                       "%Y-%m-%d %H:%M:%S.%f")}])
                        metadata_df = metadata_df.withColumn("TIMESTAMP_LOOK_UP", f.to_timestamp("TIMESTAMP_LOOK_UP"))

                        (metadata_df.write.format("delta")
                         .mode("overwrite")
                         .option("overwriteSchema", True)
                         .save(self.__entity_res_meta_path))
                    else:
                        self.__logger.error("Timestamp conversion failed. Metadata not saved.")

                except Exception as e:
                    self.__logger.error(f"Error while saving metadata: {str(e)}")

            else:
                self.__logger.info('New data not found')
                new_data.unpersist()

        except Exception as e:
            self.__logger.error('Entity resolution process function failed', e)
