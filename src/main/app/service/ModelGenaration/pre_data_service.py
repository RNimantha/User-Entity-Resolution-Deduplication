import pyspark.sql.functions as f
from src.main.app.main import get_logger
from src.main.app.utils.utilities import udf_remove_email_plus, udf_decimal_strp


class PreData:
    def __init__(self, spark, env):
        self.env = env
        self.spark = spark
        self.__logger = get_logger("Entity Resolution")

    def prep_data(self, data, columns):
        self.__logger.info('ER model generation Pre_data function started')
        try:
            for column in columns:
                if column not in data.columns:
                    data = data.withColumn(column, f.lit(None))

            data = (data.withColumn('FirstName', f.lower(f.regexp_replace('FirstName', "\\\\", '')))
                    .withColumn('LastName', f.lower(f.regexp_replace('LastName', "\\\\", '')))
                    .withColumn('InferredFirstName', f.lower(f.regexp_replace('InferredFirstName', "\\\\", '')))
                    .withColumn('InferredLastName', f.lower(f.regexp_replace('InferredLastName', "\\\\", '')))
                    .withColumn('Email', udf_remove_email_plus(f.lower('Email')))
                    .withColumn('Email2', udf_remove_email_plus(f.lower('Email2')))
                    .withColumn('Email3', udf_remove_email_plus(f.lower('Email3')))
                    .withColumn('StreetAddress', f.lower('StreetAddress'))
                    .withColumn('Suburb', f.lower('Suburb'))
                    .withColumn('Phone', f.substring(f.regexp_replace(udf_decimal_strp(f.col('Phone')), " ", ''), -9, 9))
                    .withColumn('Phone2', f.substring(f.regexp_replace(udf_decimal_strp(f.col('Phone2')), " ", ''), -9, 9))
                    .withColumn('Phone3', f.substring(f.regexp_replace(udf_decimal_strp(f.col('Phone3')), " ", ''), -9, 9))
                    .withColumn('EmailDomain', f.split(f.col('Email'), '@').getItem(0))
                    .withColumn('EmailDomain2', f.split(f.col('Email2'), '@').getItem(0))
                    .withColumn('EmailDomain3', f.split(f.col('Email3'), '@').getItem(0))
                    )

            data = (data.dropDuplicates(
                ['FirstName', 'LastName', 'Email', 'SubDate', 'StoreUserID', 'StoreUsername', 'Role', 'Suburb',
                 'Company', 'Country', 'Phone', 'Postcode', 'State', 'FullName', 'Language', 'Latitude', 'Longitude',
                 'MailchimpSource', 'AcceptsMarketing', 'Tags', 'UnsubscribeReason', 'VIP', 'WebID', 'Club', 'IPAddress',
                 'UserAgent', 'Title', 'FirstInitial', 'LastInitial', 'StreetAddress', 'Phone2', 'Phone3', 'Email2',
                 'Email3', 'InferredFirstName', 'InferredLastName', 'Gender', 'InferredGender', 'OriginalEmail',
                 'OriginalEmail2', 'OriginalEmail3', 'OriginalPhone', 'OriginalPhone2', 'OriginalPhone3', 'PhoneValidity',
                 'Phone2Validity', 'Phone3Validity', 'TaxExempt', 'EmailValidity', 'Brand'])
            )

            self.__logger.info("Pre_dara function was completed")

            return data
        except Exception as e:
            self.__logger.error("An error occurred in prep_data:", e, exc_info=True)
