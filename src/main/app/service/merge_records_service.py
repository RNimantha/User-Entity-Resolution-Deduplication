import pyspark.sql.functions as f
from pyspark.sql import Column
import re
from src.main.app.dao.datalake_dao import DatalakeDao
from src.main.app.utils.logger_util import get_logger
from src.main.app.utils.utilities import get_dataframe_count
from src.main.app.utils.schema_validity import SchemaValidationUtils
from src.main.app.model.common_model import CommonModel


class MergeRecords:
    def __init__(self, env, spark):

        self.env = env
        self.spark = spark
        self.__logger = get_logger('Entity Resolution')
        self._data_helper = DatalakeDao(self.env, self.spark, self.__logger)
        self._id_pool_path = env['storage']['src']['deltaPath']['id_pool']
        self.__data_path = env['storage']['src']['deltaPath']['data_path']
        self.__common_model = CommonModel()

        self._updated_timestamp = self.__common_model.get_updated_timestamp()
        self._longitude = self.__common_model.get_longitude()
        self._latitude = self.__common_model.get_latitude()
        self._latlon = self.__common_model.get_latlon()
        self._postcode = self.__common_model.get_postcode()
        self._state = self.__common_model.get_state()
        self._address_line_two = self.__common_model.get_address_line_two()
        self._location = self.__common_model.get_location()
        self._country = self.__common_model.get_country()

    def merge_records(self, data, output_path, brand):
        try:
            schema_validity = SchemaValidationUtils(self.env, brand)

            data = data.withColumn('BRAND', f.lit(brand))

            merged_final = data
            # # id pool changes
            merged_final = merged_final.withColumn('GROUPED_USER_ID', f.concat_ws(',', 'USER_IDS'))
            merged_final = merged_final.withColumn('UNIQUE_ID', f.sha2(f.col('GROUPED_USER_ID').cast('binary'), 256))
            merged_final = merged_final.drop('GROUPED_USER_ID')
            # merged_final = merged_final.withColumn("USER_ID", f.col("UNIQUE_ID"))  # replace unique id values to UserID
            # this is commented due User Id should be one of Id in USER_IDS nor combined one

            # # # to Identify this is a first Run
            id_pool_path = self._data_helper.get_data_path(self._id_pool_path, brand, self.__data_path)
            df = self._data_helper.read_data(id_pool_path)

            data_count = self._data_helper.get_dataframe_count(df)
            if data_count == 0:

                save_data = merged_final.select('USER_IDS', 'BRAND', 'UNIQUE_ID')
                save_data = save_data.dropDuplicates()
                save_data.write.format('delta') \
                    .mode('overwrite') \
                    .option('overwriteSchema', 'true') \
                    .save(id_pool_path)
            else:
                try:
                    id_data = self._data_helper.read_data(id_pool_path)
                    if get_dataframe_count(id_data) > 0:
                        id_data = id_data.select("UNIQUE_ID", f.explode("USER_IDS").alias("KEY_ID"))
                        df_joined = merged_final.join(id_data, merged_final['USER_ID'] == id_data['KEY_ID'],
                                                      how='left')
                        print("df_joined", df_joined.count())
                        merged_final = df_joined.withColumn("USER_ID",
                                                            f.when(id_data["UNIQUE_ID"].isNull(),
                                                                   merged_final["UNIQUE_ID"]).otherwise(
                                                                id_data["UNIQUE_ID"])).drop(id_data["UNIQUE_ID"],
                                                                                            id_data["KEY_ID"])

                        save_data = merged_final.select('USER_IDS', 'BRAND', 'UNIQUE_ID')
                        save_data = save_data.dropDuplicates()
                        save_data.write.format('delta') \
                            .mode('overwrite') \
                            .option('overwriteSchema', 'true') \
                            .save(id_pool_path)
                except Exception as e:
                    self.__logger.error('Merge id pool failed', e)
                    # pass

            print(f'client count line 220 {merged_final.count()}')

            # merged_final = merged_final.withColumn("TAGS_LIST", f.when(f.size(f.col("TAGS_LIST")) == 0,
            #                                                            f.array(f.lit(""))).otherwise(
            #     f.col("TAGS_LIST")))

            columns_list = merged_final.columns
            # columns_list.remove('USERNAMES')
            columns_list.remove('USER_ID')
            columns_list.remove('DATA_SOURCES')
            merged_final = merged_final.dropDuplicates(subset=columns_list)
            duplicate_columns = [col for col in merged_final.columns if merged_final.columns.count(col) > 1]
            print(duplicate_columns)
            merged_final = schema_validity.validate_client_schema(merged_final)
            (merged_final
             .write
             .format('delta')
             .mode('overwrite')
             .option('overwriteSchema', 'true')
             .save(f'{output_path}')
             )

            self.__logger.info(f'{merged_final.count()} data saved !')

            # print('merged_final')
            merged_final.unpersist()

        except Exception as e:
            self.__logger.error('Merge record function failed', e)
            raise

    def fix_schema_issue(self, path):
        try:
            data_df = self.spark.read.format("delta").load(path)
            (data_df
             .write
             .format("delta")
             .mode("overwrite")
             .option("overwriteSchema", "true")
             .save(path))
        except Exception as e:
            print(e)

    @staticmethod
    def apply_agg_function(col_name, func):
        if isinstance(func, Column):
            return func.alias(col_name)
        elif callable(func):
            if re.search(r'list', str(func)):
                return func(f.collect_list(f.col(col_name))).alias(col_name)
            else:
                return func(f.col(col_name)).alias(col_name)
        else:
            raise ValueError("func must be a callable or a Column object")
