import pyspark.sql.functions as f


class FormattingData:
    def __init__(self, env, spark):
        self.env = env
        self.spark = spark

    @staticmethod
    def dataset_formatting(client_master_data):

        email_validity_df = (client_master_data.select('*'))

        email_validity_df.cache()
        email_validity_updated = email_validity_df.select('EMAIL', 'EMAIL_VALIDITY')
        email_validity_df_ks = email_validity_df.to_koalas()

        email_validity_df_ks = email_validity_df_ks[['EMAIL', 'EMAIL_VALIDITY']].to_numpy().tolist()

        client_output = client_master_data

        groups = {}
        for word in email_validity_df_ks:
            email = word[0] if word and len(word) > 0 else None

            if email and isinstance(email, str) and len(email) > 0:
                groups.setdefault(email[0], []).append(word)

            else:
                continue

        return client_output, groups, email_validity_updated
