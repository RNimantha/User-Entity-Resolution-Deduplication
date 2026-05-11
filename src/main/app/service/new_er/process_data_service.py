from src.main.app.utils.logger_util import get_logger
from src.main.app.service.new_er.data_preprocessing import Preprocessing


class ProcessDataService:
    def __init__(self, env, spark):
        self.env = env
        self.spark = spark
        self.__logger = get_logger("Entity Resolution")
        self.__pre_processing = Preprocessing(self.env, self.spark)

    def process_services(self, data):
        self.__logger.info("Processing Services Start...")
        self.__logger.info('Starting data pre processing service...')
        df = self.__pre_processing.data_preprocess(data)
        df.display()
        self.__logger.info('Data pre processing service done.')

