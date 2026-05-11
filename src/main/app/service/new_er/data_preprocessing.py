from pyspark.sql import functions as F
import re
from src.main.app.utils.utilities import sort_words_udf
from datasketch import MinHash, MinHashLSH
from src.main.app.service.process_data_service import ProcessData


class Preprocessing:
    def __init__(self, spark, env):
        self.__spark = spark
        self.__env = env

    def data_preprocess(self, df):
        """
            Clean the user Spark DataFrame for deduplication:
            - Lowercase names, normalize them (remove special chars, sort words)
            - Lowercase and strip emails
            - Normalize phone numbers (digits only)
            - Strip addresses
            - Create 'combined' field
            """
        df = ProcessData(self.__env, self.__spark).process_data(df)
        df = df[['EMAIL', 'FIRST_NAME', 'LAST_NAME', 'PHONE', 'USER_ID', 'CITY', 'ORIGINAL_STREET_ADDRESS']]
        df = df.withColumn('FULL_NAME', F.concat_ws(' ', df['FIRST_NAME'].cast('string'), df['LAST_NAME'].cast('string')))
        # Clean names
        lower_name = F.lower(F.col('FULL_NAME'))
        remove_special_chars_name = F.regexp_replace(lower_name, '[^a-z ]', '')

        normalized_name = sort_words_udf(remove_special_chars_name)

        df = df.withColumn('FULL_NAME', lower_name)
        df = df.withColumn('NORMALIZED_NAME', normalized_name)

        # Clean emails
        df = df.withColumn('EMAIL', F.trim(F.lower(F.col('EMAIL'))))

        df = df.withColumn('PHONE', F.regexp_replace(F.col('PHONE'), r'\D+', ''))

        # Clean addresses
        df = df.withColumn('ORIGINAL_STREET_ADDRESS', F.trim(F.col('ORIGINAL_STREET_ADDRESS')))

        # Rebuild combined text
        df = df.withColumn(
            'COMBINED',
            F.concat_ws(
                ' ',
                F.col('FULL_NAME'),
                F.col('EMAIL'),
                F.col('ORIGINAL_STREET_ADDRESS'),
                F.col('CITY'),
                F.col('PHONE')
            )
        )

        return df

    @staticmethod
    def normalize_name(name):
        if name is None:
            return ""
        name = name.lower()
        name = re.sub(r'[^a-z ]', '', name)
        return ' '.join(sorted(name.split()))

    @staticmethod
    def get_minhash(text, num_perm=128):
        m = MinHash(num_perm=num_perm)
        for word in text.split():
            m.update(word.encode('utf8'))
        return m
