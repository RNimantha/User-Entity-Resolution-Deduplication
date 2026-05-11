import pyspark.sql.functions as f
from pyspark.sql.window import Window

from src.main.app.utils.utilities import get_dataframe_count


class UpdateEmail:
    def __init__(self, env, spark, datalake_dao):
        self.env = env
        self.spark = spark
        self.__datalake_dao = datalake_dao

    def update_emails(self, client_master_table, email_change_path):
        change_table = self.__datalake_dao.read_data(email_change_path)
        if get_dataframe_count(change_table) > 0:
            win = Window.partitionBy(['Brand', 'old_Email']).orderBy(f.desc('ChangeDate'))
            change_table = change_table.withColumn('rank', f.rank().over(win)).filter(f.col('rank') == 1).drop('rank')

            join_change_table = (change_table
                                 .withColumnRenamed('Brand', 'temp_Brand')
                                 .withColumnRenamed('old_Email', 'temp_old_Email')
                                 .withColumnRenamed('new_Email', 'temp_new_Email')
                                 .withColumnRenamed('ChangeDate', 'temp_ChangeDate')
                                 )

            updated_change_table = change_table.join(join_change_table,
                                                     (change_table.new_Email == join_change_table.temp_old_Email) &
                                                     (change_table.Brand == join_change_table.temp_Brand), 'left')
            updated_change_table = (updated_change_table
                                    .drop('temp_Brand', 'temp_old_Email')
                                    .withColumn('new_Email', f.coalesce('temp_new_Email', 'new_Email'))
                                    .withColumn('ChangeDate', f.coalesce('temp_ChangeDate', 'ChangeDate'))
                                    .drop('temp_new_Email', 'temp_ChangeDate')
                                    )

            output = (client_master_table.join(updated_change_table,
                                               (client_master_table.Brand == updated_change_table.Brand) &
                                               (client_master_table.PrimaryEmail == updated_change_table.old_Email),
                                               'left')
                      .drop(updated_change_table.Brand)
                      .drop(updated_change_table.old_Email)
                      .drop(updated_change_table.ChangeDate)
                      .withColumn('PrimaryEmail', f.coalesce('new_Email', 'PrimaryEmail'))
                      .drop('new_Email')
                      )
        else:
            output = client_master_table

        return output
