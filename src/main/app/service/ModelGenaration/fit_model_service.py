from splink import Splink
from splink.estimate import estimate_u_values
from splink.combine_models import ModelCombiner, combine_cc_estimates


class FitModel:
    def __init__(self, spark, env):
        self.env = env
        self.spark = spark
        from src.main.app.main import get_logger
        self.__logger = get_logger('Entity Resolution')

    def fit_model(self, data, settings_fn, settings_ln, settings_phone, settings_email, spark_session):
        self.__logger.info("ER fit model function started")
        try:
            settings_fn_with_u = estimate_u_values(settings_fn, data, spark_session, fix_u_probabilities=True)
            linker_fn = Splink(settings_fn_with_u, data, spark_session)

            settings_ln_with_u = estimate_u_values(settings_ln, data, spark_session, fix_u_probabilities=True)
            linker_ln = Splink(settings_ln_with_u, data, spark_session)

            settings_phone_with_u = estimate_u_values(settings_phone, data, spark_session, fix_u_probabilities=True)
            linker_phone = Splink(settings_phone_with_u, data, spark_session)

            settings_email_with_u = estimate_u_values(settings_email, data, spark_session, fix_u_probabilities=True)
            linker_email = Splink(settings_email_with_u, data, spark_session)

            fn_cc_1 = linker_ln.model.current_settings_obj.get_comparison_column("first_name")
            fn_cc_2 = linker_phone.model.current_settings_obj.get_comparison_column("first_name")
            fn_cc_3 = linker_email.model.current_settings_obj.get_comparison_column("first_name")

            fn_cc = combine_cc_estimates([fn_cc_1, fn_cc_2, fn_cc_3])

            m1 = {
                "name": "first_name",
                "model": linker_fn.model,
                "comparison_columns_for_global_lambda": [fn_cc]
            }

            ln_cc_1 = linker_fn.model.current_settings_obj.get_comparison_column("last_name")
            ln_cc_2 = linker_phone.model.current_settings_obj.get_comparison_column("last_name")
            ln_cc_3 = linker_email.model.current_settings_obj.get_comparison_column("last_name")
            ln_cc = combine_cc_estimates([ln_cc_1, ln_cc_2, ln_cc_3])

            m2 = {
                "name": "last_name",
                "model": linker_ln.model,
                "comparison_columns_for_global_lambda": [ln_cc]
            }

            phone_cc_1 = linker_ln.model.current_settings_obj.get_comparison_column("phone")
            phone_cc_2 = linker_fn.model.current_settings_obj.get_comparison_column("phone")
            phone_cc_3 = linker_email.model.current_settings_obj.get_comparison_column("phone")
            phone_cc = combine_cc_estimates([phone_cc_1, phone_cc_2, phone_cc_3])

            m3 = {
                "name": "phone",
                "model": linker_phone.model,
                "comparison_columns_for_global_lambda": [phone_cc]
            }

            email_cc_1 = linker_ln.model.current_settings_obj.get_comparison_column("email")
            email_cc_2 = linker_phone.model.current_settings_obj.get_comparison_column("email")
            email_cc_3 = linker_fn.model.current_settings_obj.get_comparison_column("email")
            email_cc = combine_cc_estimates([email_cc_1, email_cc_2, email_cc_3])

            m4 = {
                "name": "email",
                "model": linker_email.model,
                "comparison_columns_for_global_lambda": [email_cc]
            }

            mc = ModelCombiner([m1, m2, m3, m4])

            settings_combined = mc.get_combined_settings_dict()
            self.__logger.info("ER fit model function completed")
            return settings_combined
        except Exception as e:
            self.__logger.error("ER fit model function failed", e)
            raise
