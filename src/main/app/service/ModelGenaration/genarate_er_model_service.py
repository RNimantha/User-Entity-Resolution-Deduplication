import datetime
from src.main.app.main import FitModel
from src.main.app.main import LoadSetting
from src.main.app.main import PreData
from src.main.app.main import get_logger
from src.main.app.main import save_json


class GenerateERModel:
    def __init__(self, spark, env):
        self.env = env
        self.spark = spark
        self.__logger = get_logger("Client Entity Resolution ")
        self.__main_path = env['storage']['delta']['mainPath']
        self.__settings_path_temp = f"{self.__main_path}{env['erGeneration']['DeltaTable']['settings_path_temp']}"
        self.__settings_path_out_temp = f"{self.__main_path}{env['erGeneration']['DeltaTable']['settings_path_out_temp']}"
        self.__pre_er_path = f"{self.__main_path}{env['erGeneration']['DeltaTable']['pre_er_path']}"

    def generate_er_model(self, setting_path, pre_er_path, datalake_token):
        self.__logger.info("Entity resolution model generate started")
        self.__logger.info(f"Settings path: {setting_path}")
        self.__logger.info(f"Pre-ER path: {pre_er_path}")

        try:
            settings_fn, settings_ln, settings_phone, settings_email, columns = LoadSetting(self.spark,
                                                                                            self.env).load_er_settings(
                self.__settings_path_temp)  # input

            pre_er_data = self.spark.read.format('delta').load(self.__pre_er_path)

            data = PreData(self.spark, self.env).prep_data(pre_er_data, columns)

            final_settings = FitModel(self.spark, self.env).fit_model(data, settings_fn, settings_ln, settings_phone,
                                                                      settings_email, self.spark)

            save_json(final_settings, str(datetime.datetime.today().date()).replace('-', '_') + '_full_er_model.json',
                      self.__settings_path_out_temp, datalake_token)
            save_json(final_settings, 'full_er_model.json', self.__settings_path_out_temp, datalake_token)

            self.__logger.info('ER model saving completed')

        except Exception as e:
            self.__logger.error('final ER model setting save  failed', e)
            raise
