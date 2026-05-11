from src.main.app.utils.logger_util import get_logger
from src.main.app.utils.utilities import load_json


class LoadSetting:
    def __init__(self, env, spark):
        self.env = env
        self.spark = spark
        self.__logger = get_logger("Entity Resolution")

    def load_er_settings(self, path):
        self.__logger.info('load ER setting function started')
        try:

            settings_fn = load_json('settings_fn.json', path)

            for item in settings_fn['comparison_columns']:
                if 'term_frequency_adjustments' in item:
                    if item['term_frequency_adjustments'] == 'True':
                        item['term_frequency_adjustments'] = True
                    if item['term_frequency_adjustments'] == 'False':
                        item['term_frequency_adjustments'] = False
            fn_columns = [[item['col_name']] if 'col_name' in item else item['custom_columns_used'] for item in
                          settings_fn['comparison_columns']]
            fn_columns = list(set([item for sublist in fn_columns for item in sublist]))

            settings_ln = load_json('settings_ln.json', path)
            for item in settings_ln['comparison_columns']:
                if 'term_frequency_adjustments' in item:
                    if item['term_frequency_adjustments'] == 'True':
                        item['term_frequency_adjustments'] = True
                    if item['term_frequency_adjustments'] == 'False':
                        item['term_frequency_adjustments'] = False
            ln_columns = [[item['col_name']] if 'col_name' in item else item['custom_columns_used'] for item in
                          settings_ln['comparison_columns']]
            ln_columns = list(set([item for sublist in ln_columns for item in sublist]))

            settings_phone = load_json('settings_phone.json', path)
            for item in settings_phone['comparison_columns']:
                if 'term_frequency_adjustments' in item:
                    if item['term_frequency_adjustments'] == 'True':
                        item['term_frequency_adjustments'] = True
                    if item['term_frequency_adjustments'] == 'False':
                        item['term_frequency_adjustments'] = False
            phone_columns = [[item['col_name']] if 'col_name' in item else item['custom_columns_used'] for item in
                             settings_phone['comparison_columns']]
            phone_columns = list(set([item for sublist in phone_columns for item in sublist]))

            settings_email = load_json('settings_email.json', path)
            for item in settings_email['comparison_columns']:
                if 'term_frequency_adjustments' in item:
                    if item['term_frequency_adjustments'] == 'True':
                        item['term_frequency_adjustments'] = True
                    if item['term_frequency_adjustments'] == 'False':
                        item['term_frequency_adjustments'] = False
            email_columns = [[item['col_name']] if 'col_name' in item else item['custom_columns_used'] for item in
                             settings_email['comparison_columns']]
            email_columns = list(set([item for sublist in email_columns for item in sublist]))

            columns = list(set(fn_columns + ln_columns + phone_columns + email_columns))
            self.__logger.info("Load ER setting function completed")
            return settings_fn, settings_ln, settings_phone, settings_email, columns

        except Exception as e:
            self.__logger.error('Load er setting function failed', e)
            raise
