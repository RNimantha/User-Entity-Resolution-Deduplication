import pyspark.sql.functions as f
from azure.storage.queue import QueueServiceClient
from pyspark.sql.types import StructType, StructField, StringType

from src.main.app.utils.logger_util import get_logger


class DatalakeDao:

    def __init__(self, env, spark, logger):
        self.__logger = get_logger("DatalakeDao")

        self.__agency_name = env['agency_name']
        self.__main_path = env['storage']['delta']['mainPath']
        self.__spark = spark
        self.__meta_path = env['storage']['src']['deltaPath']['metadata_path']
        self.__data_path = env['storage']['src']['deltaPath']['data_path']
        self.__logger = logger

    def get_data_path(self, brand_name, sub_path, data_path):
        if brand_name is not None:
            return f"{self.__main_path}{self.__agency_name}/{brand_name}{sub_path}{data_path}"
        else:
            return f"{self.__main_path}{self.__agency_name}{sub_path}{data_path}"

    def get_common_data_path(self, sub_path):
        return f"{self.__main_path}{self.__agency_name}/{sub_path}"

    def read_incremental_data(self, brand_name, sub_path, format_meta_path, filter_column, filter_value, column):
        empty_df = self.empty_dataframe(self.__spark)
        try:
            max_date = None
            if format_meta_path is not None:
                meta_path = self.get_data_path(brand_name, format_meta_path, self.__meta_path)
                max_date = self.get_max_record(meta_path, filter_column, filter_value, column)
            path = self.get_data_path(brand_name, sub_path, self.__data_path)
            data_df = self.__spark.read.format("delta").load(path)
            if max_date != '0' and max_date is not None:
                data_df = data_df.filter(f.col('UpdatedTimestamp') >= max_date)
            return data_df
        except Exception as e:
            self.__logger.error(e)
            return empty_df

    def get_max_record(self, path, filter_column, filter_value, column):
        try:
            delta_df = self.__spark.read.format("delta").load(path)
            if filter_column and filter_value:
                delta_df = delta_df.filter(f.col(filter_column) == filter_value)
            delta_df = delta_df.agg({column: 'max'}).collect()[0][0]
            return delta_df
        except Exception as e:
            self.__logger.error(e)
            if "is not a Delta table" in str(e) or "Path does not exist" in str(e):
                self.__logger.error("Path does not exist, trying to re-run...")
                return '0'
            raise TypeError(f"error reading meta data : {e}")

    def write_meta_data(self, brand_name, sub_path, df):
        try:
            path = self.get_data_path(brand_name, sub_path, self.__meta_path)
            delta_df = df.write \
                .format("delta") \
                .mode("append") \
                .options(mergeSchema="true") \
                .save(path)
            return delta_df
        except Exception as e:
            self.__logger.error(e)
            raise TypeError(f"error writing meta data : {e}")

    @staticmethod
    def get_queue_client(agency_name, que_name_1, cpu_number, azure_connection_path):
        queue_service_client = QueueServiceClient.from_connection_string(azure_connection_path)
        queue_name = f'{agency_name}-{que_name_1}-{str(cpu_number)}'
        print(queue_name)
        return queue_service_client.get_queue_client(queue_name)

    def read_data(self, path):
        empty_df = self.empty_dataframe(self.__spark)
        try:
            data_df = self.__spark.read.format("delta").load(path)
            print(data_df.count())
            return data_df
        except Exception as e:
            self.__logger.error(e)
            return empty_df

    @staticmethod
    def empty_dataframe(spark):
        empty_schema = StructType([StructField("column1", StringType(), True)])
        # Create an empty DataFrame with the specified schema
        data_df = spark.createDataFrame([], schema=empty_schema)
        return data_df

    def get_dataframe_count(self, data_df):
        data_df_count = 0  # Default value
        try:
            if data_df is not None:
                count_result = data_df.count()

                if isinstance(count_result, int):
                    # If count_result is an integer, use it as the count
                    data_df_count = count_result
                else:
                    # Handle unexpected count result (e.g., if it's a Series or DataFrame)
                    print("Unexpected count result:", count_result)
            else:
                # Handle the case where data_df is None
                print("data_df is None, cannot compute count")
            return data_df_count
        except Exception as e:
            print(str(e))
            return data_df_count
