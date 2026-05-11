import pyspark.sql.functions as f

from src.main.app.utils.logger_util import get_logger
from src.main.app.utils.utilities import udf_remove_email_plus, udf_decimal_strp
from src.main.app.model.process_data_model import ProcessDataModel


class ProcessData:
    def __init__(self, env, spark):
        self.env = env
        self.spark = spark
        self.__logger = get_logger("Entity Resolution")
        self.__model = ProcessDataModel()

    def process_data(self, data):
        self.__logger.info('Process data function started')

        try:
            filtered_df = data

            email_columns = self.__model.email_columns()
            name_columns = self.__model.name_columns()
            phone_columns = self.__model.phone_columns()

            for col in name_columns:
                filtered_df = filtered_df.withColumn(col, self.clean_name(col))
                filtered_df = filtered_df.withColumn(col, f.lower(f.regexp_replace(col, "\\\\", '')))

            for col in email_columns:
                filtered_df = filtered_df.withColumn(col, udf_remove_email_plus(f.lower(col)))

            for col in phone_columns:
                filtered_df = filtered_df.withColumn(col, udf_decimal_strp(f.col(col)))

            data_prepared = (filtered_df
                             .withColumn('EMAIL_DOMAIN', f.split(f.col('EMAIL'), '@').getItem(0))
                             .withColumn('EMAIL_DOMAIN_TWO', f.split(f.col('EMAIL_TWO'), '@').getItem(0))
                             .withColumn('EMAIL_DOMAIN_THREE', f.split(f.col('EMAIL_THREE'), '@').getItem(0))
                             )

            self.__logger.info("Process data function is completed")

            self.__logger.info(f'client count line 81 {data_prepared.count()}')
            return data_prepared
        except Exception as e:
            self.__logger.error('process data function failed', e)
            raise

    @staticmethod
    def clean_name(col_name):
        return f.lower(f.regexp_replace(f.regexp_replace(col_name, '\-', ' '), r"[^a-zA-Z ]", ''))
