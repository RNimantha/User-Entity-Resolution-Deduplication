from src.main.app.model.client_model import ClientModel
import pyspark.sql.functions as f


class SchemaValidationUtils:
    def __init__(self, env, brand):
        self.client_schema_model = ClientModel(env, brand)

    def validate_client_schema(self, client_df):
        df_columns = client_df.columns
        schema_attributes = self.client_schema_model.get_client_model_attributes()
        missing_cols = [col for col in schema_attributes if col not in df_columns]
        additional_cols = [col for col in df_columns if col not in schema_attributes]

        if missing_cols:
            for col in missing_cols:
                client_df = client_df.withColumn(col, f.lit(None))
        # if additional_cols:
        #     for col in additional_cols:
        #         client_df = client_df.drop(col)

        return client_df