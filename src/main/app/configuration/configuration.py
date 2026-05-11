import os
import sys

import yaml

from src.main.app.utils.logger_util import get_config_logger


class Configuration:
    def __init__(self):
        self.__logger = get_config_logger('Config Logger')
        self.__env = None
        self.__agency_name = None
        self.__brand_queue = None
        self.__active_profile = None
        self.__env_status = True
        self.__cpu_number = True
        self.__config_base_path = os.path.abspath(__file__ + "/../../../resources/")
        self.create_env()

    def create_env(self):
        default_profile_file = self.__config_base_path + '/application.yml'
        self.__active_profile = self.read(default_profile_file)['profiles']['active']

        if "APP_ENV" in os.environ:
            self.__active_profile = os.getenv('APP_ENV')
        if "AGENCY_NAME" in os.environ:
            self.__agency_name = os.getenv('AGENCY_NAME')
        if "APP_NAME" in os.environ:
            self.__app = os.getenv('APP_NAME')
        if "BRAND_QUEUE" in os.environ:
            self.__brand_queue = os.getenv('BRAND_QUEUE')
        if "CPU_NUMBER" in os.environ:
            self.__cpu_number = os.getenv('CPU_NUMBER')

        try:
            from pyspark.dbutils import DBUtils
            dbutils = DBUtils()
            if dbutils.widgets.get("AGENCY_NAME") is not None:
                self.__agency_name = dbutils.widgets.get("AGENCY_NAME")
            if dbutils.widgets.get("APP_ENV") is not None:
                self.__active_profile = dbutils.widgets.get("APP_ENV")
            if dbutils.widgets.get("APP_NAME") is not None:
                self.__app = dbutils.widgets.get("APP_NAME")
            if dbutils.widgets.get("BRAND_QUEUE") is not None:
                self.__brand_queue = dbutils.widgets.get('BRAND_QUEUE')
            if dbutils.widgets.get("CPU_NUMBER") is not None:
                self.__cpu_number = dbutils.widgets.get('CPU_NUMBER')
        except Exception as e:
            self.__logger.error('No configuration from databricks', e)

        if self.__agency_name is None:
            self.__logger.error("Please check environment configurations")
            sys.exit()

        active_profile_file = self.__config_base_path + '/application-' + self.__active_profile + '.yml'
        self.__env = self.read(active_profile_file)
        self.__env['agency_name'] = self.__agency_name
        self.__env['brand_queue'] = self.__brand_queue
        self.__env['cpu_number'] = self.__cpu_number

    def read(self, active_profile_file):
        try:
            file = open(r'' + active_profile_file)
        except (IOError, OSError) as exc:
            self.__env_status = False
            self.__logger.error('No environment configured as ' + os.getenv('APP_ENV'))
            sys.exit()

        with file:
            try:
                return yaml.load(file, Loader=yaml.FullLoader)
            except yaml.YAMLError as exc:
                self.__env_status = False
                self.__logger.exception(str(exc))
                sys.exit()

    def get_env(self):
        return self.__env

    def get_agency_name(self):
        return self.__agency_name

    def get_app(self):
        return self.__app

    def get_active_profile(self):
        return self.__active_profile

    def get_env_error(self):
        return self.__env_status
