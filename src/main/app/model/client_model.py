from src.main.app.dao import client_schema_dao


class ClientModel:

    def __init__(self, env, brand):
        self.__env = env
        schema_init = client_schema_dao.ClientSchemaDao(self.__env, brand)
        self.__client_schema = schema_init.get_serve_layer_schema()

    def get_client_model_attributes(self):
        column_names = [column[0] for column in self.__client_schema]
        attributes = list(column_names)
        return attributes

    def get_client_model_data_types(self):
        column_names = [column[2] for column in self.__client_schema]
        attributes = list(column_names)
        return attributes
