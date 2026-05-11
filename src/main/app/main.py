# Databricks notebook source
# MAGIC %pip install -r ../../../requirements.txt

# COMMAND ----------

import time
import uuid

import pyspark.sql.functions as f

from src.main.app.configuration.configuration import Configuration
from src.main.app.configuration.spark_configuration import SparkConfiguration
from src.main.app.dao.datalake_dao import DatalakeDao
from src.main.app.service.client_master_genaretion_service import ClientMasterGeneration
from src.main.app.service.entity_resolution_process import EntityResolutionProcess
from src.main.app.utils.logger_util import config_logstash, get_logger
from src.main.app.utils.utilities import delete_checkpoint_dir, get_dataframe_count


def main():
    env_config = Configuration()
    env = env_config.get_env()
    app = env_config.get_app()

    # getting logstash details in environment
    logstash_config = env['logstash']
    config_logstash(logstash_config)
    active_profile = env_config.get_active_profile()
    logger = get_logger(env['application_name'])
    logger.info("Config active profile \"%s\" is loaded..." % active_profile)
    spark = SparkConfiguration(env).spark_session()

    # start running a job
    job_id = str(uuid.uuid4())

    start_time = time.time()

    agency_name = env['agency_name']
    checkpoint_directory = env['storage']['src']['deltaPath']['checkpoint_directory']

    AZURE_STORAGE_CONNECTION_STRING = env['azure']['storage']['AZURE_STORAGE_CONNECTION_STRING']
    pre_er_path = env['storage']['src']['deltaPath']['pre_er_path']
    data_path = env['storage']['src']['deltaPath']['data_path']

    QUEUE_NAME1 = env['brand_queue']
    CPU_NUMBER = env['cpu_number']
    datalake_dao = DatalakeDao(env, spark, logger)
    azure_key = env['azure']['storage']['accountName']

    try:
        if app == 'client master generation':
            logger.info("success")
            pass
        queue_client = datalake_dao.get_queue_client(agency_name, QUEUE_NAME1, CPU_NUMBER,
                                                     AZURE_STORAGE_CONNECTION_STRING)

        brand_messages = queue_client.receive_messages(messages_per_page=32, visibility_timeout=1)
        message_list = []
        brand_list = []

        for msg_batch in brand_messages.by_page():
            for msg in msg_batch:
                message_map = {
                    'id': msg.id,
                    'content': msg.content,
                    'pop_receipt': msg.pop_receipt
                }
                brand_list.append(msg.content)
                message_list.append(message_map)

        print(brand_list)

        for message in message_list:
            try:
                brand = message['content']
                print("Processing Brand:", brand)

                pre_er_full_path = datalake_dao.get_data_path(brand, pre_er_path, data_path)
                client_data = spark.read.format('delta').load(pre_er_full_path)

                if get_dataframe_count(client_data) == 0:
                    pass

                if app == 'entity resolution':
                    print('Start Entity Resolution Job')
                    try:
                        try:
                            logger.info('%s: START ENTITY RESOLUTION JOB', brand)

                            checkpoint_folder_name = str(brand) + '-' + str(job_id)

                            checkpoint_directory1 = f"{checkpoint_directory}/data/{checkpoint_folder_name}/"
                            print(f"Checkpoint directory: {checkpoint_directory1}")
                            logger.info('RUNNING BRAND IS %s', brand)

                            try:
                                logger.info('%s: CREATE SPARK SESSION FOR BRAND: %s', brand, brand)
                                spark = spark
                                try:
                                    # running_queue_client.send_message(brand)
                                    logger.info('%s: Sent Brand to Running Queue', brand)

                                    logger.info('%s: START entity_resolution_process FUNCTION', brand)

                                    sc = EntityResolutionProcess(env, spark, brand).entity_resolution_process(
                                        checkpoint_directory1,
                                        client_data)

                                    logger.info('%s: END entity_resolution_process FUNCTION', brand)

                                    end_time = time.time()
                                    processing_time = str(round((end_time - start_time) / 60, 2))

                                    logger.info('%s: ENTITY RESOLUTION RUNNING TIME %s MINUTES', brand, processing_time)

                                    logger.info('CLIENT MASTER GENERATION: START client_master_regeneration FUNCTION')
                                    ClientMasterGeneration(env, spark, brand).client_master_regeneration()

                                    logger.info('CLIENT MASTER GENERATION: END client_master_regeneration FUNCTION')

                                    # delete_brand_from_queue(queue_client=running_queue_client, brand=brand)
                                    queue_client.delete_message(message['id'], message['pop_receipt'])
                                except Exception as error:

                                    logger.error("%s: ENTITY RESOLUTION FUNCTION ERROR  %s", brand, error)
                                    raise

                            except Exception as error:

                                logger.error("SPARK CONFIGURATION ERROR  %s", error)
                                raise

                        except Exception as error:
                            logger.error("STORAGE QUEUE RECEIVE MESSAGE ERROR  %s", error)
                            raise

                        try:
                            delete_checkpoint_dir(sc, checkpoint_directory1, azure_key)
                            logger.info("CHECK POINT IS DELETED %s", brand)
                        except Exception as e:
                            logger.error("Check point not deleted", e)
                            raise

                    except Exception as e:
                        logger.error(" Entity Resolution: Queue Authenticating Failed", e)

            except Exception as e:
                logger.error(e)
                pass

    except Exception as e:
        logger.error(e)


if __name__ == '__main__':
    main()
