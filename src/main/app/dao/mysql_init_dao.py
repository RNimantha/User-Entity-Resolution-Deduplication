import mysql.connector
from mysql.connector import ProgrammingError
from src.main.app.utils.logger_util import get_logger


class MysqlInitDao:

    def __init__(self, env):
        self.__host = env['mysql']['host']
        self.__username = env['mysql']['username']
        self.__password = env['mysql']['password']
        self.__database_name = env['mysql']['database']
        self._agency_name = env['agency_name']
        self.__table_name = "data_source_config"
        self.__brands_table_name = "brands"

    def get_brands_config(self):
        host = self.__host
        username = self.__username
        password = self.__password
        database = self.__database_name
        table = self.__table_name
        brands_table = self.__brands_table_name
        agency = self._agency_name

        connection = mysql.connector.connect(user=username, password=password, host=host, database=database)

        cursor = connection.cursor()

        query = "SELECT dc.master_db_name, dc.master_url, dc.master_user_name, dc.master_password, dc.master_driver_class " \
                "FROM " + database + "." + table + " dc " \
                                                   "INNER JOIN " + database + "." + brands_table + " b " \
                                                                                                   "ON dc.master_db_name = b.brand " \
                                                                                                   "WHERE dc.common_status = 'ACTIVE' " \
                                                                                                   "AND b.tenant = '" + agency + "' " \
                                                                                                                                 "ORDER BY dc.master_db_name"

        try:
            cursor.execute(query)
            results = cursor.fetchall()
            connection.commit()
            connection.close()
            return results
        except (ProgrammingError, Exception) as exc:
            print(str(exc))

        connection.commit()
        connection.close()
