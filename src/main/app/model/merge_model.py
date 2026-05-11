from src.main.app.utils.utilities import udf_string_get_mode, udf_string_array_get_mode, udf_string_most_populated, \
    udf_all_true, udf_double_array_get_mode, udf_string_flatten_lists, udf_any_true, udf_get_unique_values, \
    udf_get_record_id, udf_get_store_user_ids, udf_min, udf_list_row_to_list, get_dataframe_count
from pyspark.sql import functions as f
from pyspark.sql import Column


class MergeModel:
    def __init__(self):
        self._user_id = 'USER_ID'
        self._email_twos = 'EMAIL_TWOS'
        self._email_threes = 'EMAIL_THREES'
        self._phone_twos = 'PHONE_TWOS'
        self._phone_threes = 'PHONE_THREES'
        self._record_id = 'RECORD_ID'
        self._data_sources = 'DATA_SOURCES'
        self._store_user_id = 'STORE_USER_ID'
        self._created_timestamp = 'CREATED_TIMESTAMP'
        self._updated_timestamp = 'UPDATED_TIMESTAMP'
        self._dob = "DOB"
        self._latlon = "LATLON"
        self._location = "LOCATION"

    @staticmethod
    def agg_columns_one():
        agg_columns = {
            # 'IP_ADDRESS': udf_string_get_mode(f.collect_list('IP_ADDRESS')),
            # 'USER_AGENT': udf_string_get_mode(f.collect_list('USER_AGENT')),
            'FULL_NAME': udf_string_get_mode(f.collect_list('FULL_NAME')),
            'TITLE': udf_string_get_mode(f.collect_list('TITLE')),
            'FIRST_NAME': udf_string_get_mode(f.collect_list('FIRST_NAME')),
            'LAST_NAME': udf_string_get_mode(f.collect_list('LAST_NAME')),
            # 'FIRST_INITIAL': udf_string_get_mode(f.collect_list('FIRST_INITIAL')),
            # 'LAST_INITIAL': udf_string_get_mode(f.collect_list('LAST_INITIAL')),
            'INFERRED_FIRST_NAME': udf_string_get_mode(f.collect_list('INFERRED_FIRST_NAME')),
            'INFERRED_LAST_NAME': udf_string_get_mode(f.collect_list('INFERRED_LAST_NAME')),
            'COMPANY_NAME': f.last('COMPANY_NAME'),
            # 'ROLE': f.last('ROLE'),
            # 'LOCATION': udf_string_array_get_mode(udf_string_most_populated(f.collect_list(
            #     f.struct('STREET_ADDRESS', 'SUBURB', 'POSTCODE', 'STATE', 'COUNTRY')))),
            'LOCATION': udf_string_array_get_mode(udf_string_most_populated(f.collect_list(
                f.struct('POSTCODE', 'STATE', 'COUNTRY', 'ADDRESS_LINE_TWO')))),

            'ACCEPT_EMAIL_MARKETING': udf_all_true(f.collect_list('ACCEPT_EMAIL_MARKETING')),
            'ACCEPT_SMS_MARKETING': udf_all_true(f.collect_list('ACCEPT_SMS_MARKETING')),
            'LATLON': udf_double_array_get_mode(
                f.collect_list(f.struct('LATITUDE', 'LONGITUDE'))),
            'TAGS': udf_string_flatten_lists(f.collect_list('TAGS'))
        }
        return agg_columns

    @staticmethod
    def agg_columns_two():
        agg_columns = {
            'RECORD_ID': udf_get_record_id(f.collect_list(f.struct('RECORD_ID', 'UPDATED_TIMESTAMP'))),
            'USER_ID': udf_get_record_id(f.collect_list(f.struct('USER_ID', 'UPDATED_TIMESTAMP'))),
            'DATA_SOURCES': udf_get_store_user_ids(f.collect_list(f.struct('SOURCE_USER_ID', 'DATA_SOURCE'))),
            # 'SOURCE_USER_ID': f.first('SOURCE_USER_ID'),
            # 'STORE_USERNAME': f.first('STORE_USERNAME'),
            # 'BRAND': f.first('BRAND'),
            'CREATED_TIMESTAMP': f.min(f.to_date(f.col('CREATED_TIMESTAMP'))),
            'UPDATED_TIMESTAMP': f.max('UPDATED_TIMESTAMP'),
            'RECORDS': f.collect_list('RECORD_ID'),
            'EMAILS': f.collect_list('EMAIL'),
            'EMAIL_TWOS': f.collect_list('EMAIL_TWO'),
            'EMAIL_THREES': f.collect_list('EMAIL_THREE'),
            'PHONES': f.collect_list('PHONE'),
            'PHONE_TWOS': f.collect_list('PHONE_TWO'),
            'PHONE_THREES': f.collect_list('PHONE_THREE'),
            'USER_IDS': f.collect_list('USER_ID'),
            'TAGS_LIST': f.collect_list('TAGS'),
            # 'SUB_DATE': f.min('SUB_DATE'),
            # 'USER_NAMES': udf_get_store_user_ids(f.collect_list(f.struct('STORE_USERNAME', 'DATA_SOURCE'))),
            # 'MAILCHIMP_SOURCE': udf_get_unique_values(f.collect_list('MAILCHIMP_SOURCE')),
            # 'UNSUBSCRIBE_REASON': udf_get_unique_values(f.collect_list('UNSUBSCRIBE_REASON')),
            'DOB': udf_min(f.collect_list(f.col('DOB').cast('timestamp'))),
            # 'SOURCE': udf_get_unique_values(f.collect_list('SOURCE')),
            # 'INDUSTRY': udf_get_unique_values(f.collect_list('INDUSTRY')),
            # 'GOOGLE_DATA_SHEETS_INFOR': udf_string_flatten_lists(f.collect_list('GOOGLE_DATA_SHEETS_INFOR')),
            # 'CLUB_ACTIVE_STATUS': f.last('CLUB_ACTIVE_STATUS', ignorenulls=True)
        }

        return agg_columns

    def drop_columns(self):
        cols = [self._email_twos, self._email_threes, self._phone_twos, self._phone_threes]
        return cols

    def duplicate_columns(self):
        cols = [self._user_id, self._record_id, self._data_sources, self._store_user_id, self._created_timestamp,
                self._updated_timestamp, self._dob, self._latlon, self._location]
        return cols
