import pyspark.sql.functions as f
from src.main.app.dao.datalake_dao import DatalakeDao
from src.main.app.model.common_model import CommonModel
from src.main.app.service.formatingData_service import FormattingData
from src.main.app.service.primaryEmail_service import PrimaryEmail
from src.main.app.utils.logger_util import get_logger
from src.main.app.utils.utilities import udf_AM_status, get_dataframe_count
from src.main.app.model.master_genaration_model import MasterGenerationModel
from src.main.app.model.common_model import CommonModel
from src.main.app.utils.schema_validity import SchemaValidationUtils


class ClientMasterGeneration:

    def __init__(self, env, spark, brand):
        self.env = env
        self.spark = spark
        self.__logger = get_logger(" Client Master Generations")
        self.__brand = brand
        self.__datalake_dao = DatalakeDao(env, spark, self.__logger)
        data_path = env['storage']['src']['deltaPath']['data_path']
        client_master_path = env['storage']['input']['client_master_path']
        save_path = env['storage']['output']['save_path']
        self.__client_master_path = self.__datalake_dao.get_data_path(self.__brand, client_master_path, data_path)
        self.__save_path = self.__datalake_dao.get_data_path(brand, save_path, data_path)
        self.__model = MasterGenerationModel()
        self.__common_model = CommonModel()
        self.__values_to_replace = self.__model.value_to_replace()
        self.__values_replace = self.__model.value_replace()
        self._email = self.__common_model.get_email()
        self._primary_email = self.__common_model.get_primary_email()
        self._email_validity = self.__common_model.get_email_validity()
        self._primary_email_validity = self.__common_model.get_primary_email_validity()
        self._emails = self.__common_model.get_emails()
        self._user_id = self.__common_model.get_userid()
        self._postcode = self.__common_model.get_postcode()
        self.__schema_validity = SchemaValidationUtils(self.env, brand)

    def client_master_regeneration(self):
        self.__logger.info('CLIENT MASTER GENERATION: START THE PROCESS')
        sc = self.spark.sparkContext

        self.__logger.info('CLIENT MASTER GENERATION: START READ client_post_er_path')
        client_master_data = self.__datalake_dao.read_data(self.__client_master_path)
        if get_dataframe_count(client_master_data) == 0:
            self.__logger.error('The client Post ER data is empty')

        self.__logger.info('CLIENT MASTER GENERATION: START dataset_formatting function')
        client_master_df1, groups, valid_new = FormattingData(self.env, self.spark).dataset_formatting(
            client_master_data)

        self.__logger.info('CLIENT MASTER GENERATION: START primary_email_identifier function')

        valid_new = (valid_new.withColumnRenamed(self._email, self._primary_email)
                     .withColumnRenamed(self._email_validity, self._primary_email_validity))

        client_master_df1 = client_master_df1.withColumn(self._primary_email,
                                                         PrimaryEmail(self.env,
                                                                      self.spark).primary_email_identifier(
                                                             groups)(f.col(self._emails)))

        self.__logger.info('CLIENT MASTER GENERATION: START updated_final_email_validation count')

        updated_final_email_validation = client_master_df1.drop(self._primary_email_validity).join(
            valid_new.select(self._primary_email, self._primary_email_validity), on=self._primary_email, how='left')
        updated_final_email_validation.cache()

        client_master_final = updated_final_email_validation.select('*')

        client_master_final = client_master_final.dropDuplicates(subset=[self._user_id])

        transformations = self.__model.transformation_model()

        for column in client_master_final.columns:
            if column in transformations["init_cap_columns"]:
                client_master_final = client_master_final.withColumn(column, f.initcap(f.col(column)))
            elif column in transformations["email_columns"]:
                client_master_final = client_master_final.withColumn(column, f.when(f.col(column).contains("@"),
                                                                                    f.col(column)).otherwise(None))
            elif column in transformations["phone_columns"]:
                client_master_final = client_master_final.withColumn(column, f.when(f.col(column).rlike("[A-Za-z]"),
                                                                                    None).otherwise(f.col(column)))

        if transformations["gender_column"] in client_master_final.columns:
            client_master_final = client_master_final.replace("null", None, subset=[transformations["gender_column"]])

        client_master_final.cache()

        # remove postcode string null values
        client_master_final = client_master_final.withColumn(self._postcode,
                                                             f.when(f.col(self._postcode) == 'null',
                                                                    f.lit(' ')).otherwise(
                                                                 f.col(self._postcode)))

        client_master_final = self.replace_values(client_master_final, self.__values_replace, self.__values_to_replace)
        client_master_final = self.__schema_validity.validate_client_schema(client_master_final)

        self.__logger.info('CLIENT MASTER GENERATION: START WRITING client_master_final')
        (client_master_final.write.format("delta")
         .mode("overwrite")).option("mergeSchema", "true").save(self.__save_path)

        return sc

    @staticmethod
    def replace_values(client_master_final, value_replace, value_to_replace):
        for column_name, data_type in client_master_final.dtypes:
            if data_type == 'string':
                client_master_final = client_master_final.withColumn(column_name,
                                                                     f.when(f.col(column_name) == value_replace,
                                                                            f.lit(None)).otherwise(f.col(column_name)))
                client_master_final = client_master_final.withColumn(column_name,
                                                                     f.when(f.col(column_name) == value_to_replace,
                                                                            f.lit(None)).otherwise(f.col(column_name)))
            elif data_type == 'boolean':
                client_master_final = client_master_final.withColumn(column_name,
                                                                     f.when(f.col(column_name) == value_replace,
                                                                            f.lit(False)).otherwise(f.col(column_name)))
                client_master_final = client_master_final.withColumn(column_name,
                                                                     f.when(f.col(column_name) == value_to_replace,
                                                                            f.lit(False)).otherwise(f.col(column_name)))

        return client_master_final
