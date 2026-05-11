import mysql.connector
from src.main.app.model.client_schema_model import ClientSchemaModel


class ClientSchemaDao:

    def __init__(self, env, brand):
        self.__host = env['mysql']['host']
        self.__username = env['mysql']['username']
        self.__password = env['mysql']['password']
        client_model = ClientSchemaModel()
        self.__attributes = client_model.get_client_schema_model_attributes()
        self.__brand = brand

    def get_serve_layer_schema(self):
        host = self.__host
        username = self.__username
        password = self.__password
        database = self.__brand
        table = '_customer_schema'

        connection = mysql.connector.connect(user=username, password=password, host=host, database=database)

        cursor = connection.cursor()

        attributes = ', '.join(map(lambda x: f"{x}", self.__attributes))

        query = "SELECT " + attributes + " FROM " + database + "." + table

        try:
            cursor.execute(query)
            results = cursor.fetchall()
            connection.commit()
            connection.close()
            return results
        except Exception as exc:
            print(str(exc))

        connection.commit()
        connection.close()
