class MasterGenerationModel:
    def __init__(self):
        self.__values_replace = "default_value"
        self.__values_to_replace = "Defaultvalue"

    @staticmethod
    def transformation_model():
        transformations = {
            "init_cap_columns": ["FIRST_NAME", "LAST_NAME", 'INFERRED_FIRST_NAME', 'INFERRED_LAST_NAME', "SUBURB"],
            "email_columns": ['EMAIL', 'EMAIL_TWO', 'EMAIL_THREE', "PRIMARY_EMAIL"],
            "phone_columns": ["PRIMARY_PHONE", 'PHONE', 'PHONE_TWO', 'PHONE_THREE'],
            "gender_column": "GENDER"
        }
        return transformations

    def value_replace(self):
        return self.__values_replace

    def value_to_replace(self):
        return self.__values_to_replace
