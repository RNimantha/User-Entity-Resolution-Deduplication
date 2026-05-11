import json
import os
import time
import uuid
import pyspark.sql.functions as f
from graphframes import GraphFrame
from splink import Splink
from src.main.app.utils.logger_util import get_logger


class DedupNewBrand:
    def __init__(self, env, spark):
        self.env = env
        self.spark = spark
        self.__logger = get_logger("Entity Resolution")

    def dedup_new_brand(self, brand, data, graph_path):

        self.__logger.info('Dedup_new_brand function Start')
        try:
            self.__logger.info('setting start')
            __resource_path = os.path.abspath(__file__ + "/../../../resources/assets/json/")
            with open(__resource_path + "/full_er_model.json", 'r') as json_file:
                try:
                    settings = json.load(json_file)
                except Exception as error_json:
                    if "Expecting value: line 1 column 1 (char 0)" in str(error_json):
                        pass
                    else:
                        raise error_json
            self.__logger.info('setting end')

            columns = [[item['col_name']] if 'col_name' in item else item['custom_columns_used'] for item in
                       settings['comparison_columns']]
            columns = list(set([item for sublist in columns for item in sublist]))

            for column in columns:
                if column not in data.columns:
                    data = data.withColumn(column, f.lit(None))

            self.__logger.info("%s: START Splink Model FUNCTION IN dedup_new_brand FUNCTION", brand)

            model_new = Splink(settings, data, self.spark)
            df_edges = model_new.manually_apply_fellegi_sunter_weights()

            self.__logger.info("%s: END Splink Model FUNCTION IN dedup_new_brand FUNCTION", brand)

            df_edges.cache()
            nodes = data.select('RECORD_ID').withColumnRenamed('RECORD_ID', 'id')
            # print(type(nodes))

            nodes.cache()

            nodes.write.format('delta').mode('overwrite').save(f'{graph_path}/nodes')

            time.sleep(10)

            edges = df_edges.filter((f.col('match_probability') >= 0.99999) |
                                    ((f.col('gamma_email') == 2) & (~f.col('gamma_last_name').isin([0, 1])) & (
                                        ~f.col('gamma_first_name').isin([0, 1])) & (
                                         ~f.col('gamma_location').isin([0, 1])) & (
                                         ~f.col('gamma_phone').isin([0, 1]))) |
                                    ((f.col('gamma_phone') == 2) & (~f.col('gamma_last_name').isin([0, 1])) & (
                                        ~f.col('gamma_first_name').isin([0, 1])) & (
                                         ~f.col('gamma_location').isin([0, 1])) & (
                                         ~f.col('gamma_email').isin([0, 1]))) |
                                    ((f.col('gamma_first_name') == 3) & (f.col('gamma_last_name') == 3) & (
                                        ~f.col('gamma_phone').isin([0, 1])) & (
                                         ~f.col('gamma_location').isin([0, 1])) & (
                                         ~f.col('gamma_email').isin([0, 1])))
                                    ).select('RECORD_ID_l', 'RECORD_ID_r').withColumnRenamed('RECORD_ID_l',
                                                                                           'src').withColumnRenamed(
                'RECORD_ID_r', 'dst')

            edges.cache()

            self.__logger.info("%s: START WRITING EDGES DATA IN dedup_new_brand FUNCTION", brand)

            edges.write.format('delta').mode('overwrite').save(f'{graph_path}/edges')
            time.sleep(10)

            self.__logger.info("%s: END WRITING EDGES DATA IN dedup_new_brand FUNCTION", brand)

            time.sleep(10)
            self.__logger.info("%s: START GraphFrame FUNCTION IN dedup_new_brand FUNCTION", brand)
            g = GraphFrame(nodes, edges)

            time.sleep(10)
            g.cache()
            time.sleep(10)

            cc = g.connectedComponents()

            self.__logger.info("%s: END GraphFrame FUNCTION IN dedup_new_brand FUNCTION", brand)

            cc = cc.select('id',
                           f.concat(f.col("component").cast('string'), f.lit('-'), f.lit(str(uuid.uuid4()))).alias(
                               'component'))
            cc.cache()

            self.__logger.info("%s: START WRITING COMPONENTS DATA IN dedup_new_brand FUNCTION", brand)
            cc.write.format('delta').mode('overwrite').save(f'{graph_path}/components')
            self.__logger.info("%s: END WRITING COMPONENTS DATA IN dedup_new_brand FUNCTION", brand)

            nodes.unpersist()
            edges.unpersist()
            cc.unpersist()
            df_edges.unpersist()

        except Exception as e:
            self.__logger.error('Dedup_new_brand function fail', e)
            raise
