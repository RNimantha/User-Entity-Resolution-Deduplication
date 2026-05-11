import json
import os
from collections import Counter
from datetime import datetime

import pyspark.sql.functions as f
from azure.storage.filedatalake import DataLakeServiceClient
from pyspark.sql.types import BooleanType, DoubleType, TimestampType, MapType
from pyspark.sql.functions import col, collect_list, udf
from pyspark.sql.types import ArrayType, StringType


def get_current_datetime():
    now = datetime.now()
    dt_string = now.strftime("%d/%m/%Y %H:%M:%S")
    return dt_string


#####################################################


# email automations function.

def set_df_columns_nullable(spark, df, not_null_column, nullable=True):
    for struct_field in df.schema:
        if struct_field.name not in not_null_column:
            struct_field.nullable = nullable
    df_mod = spark.createDataFrame(df.rdd, df.schema)
    return df_mod


# function for delete checkpoints
def delete_checkpoint_dir(sc, checkpoint_directory, key):
    try:
        sc._jsc.hadoopConfiguration().set('fs.defaultFS', key)

        fs_custom = (sc._jvm.org
                     .apache.hadoop
                     .fs.FileSystem
                     .get(sc._jsc.hadoopConfiguration())
                     )

        fs_custom.delete(sc._jvm.org.apache.hadoop.fs.Path(checkpoint_directory), True)
    except Exception as error:
        print(error)


# function to load json

def load_json(file_name, file_path):
    print(f"Loading {file_name} from {file_path}")
    resource_path = os.path.abspath(__file__ + "/../../../resources/assets/json/")
    data = json.loads(resource_path)
    return data


# function to save json.

def save_json(file, file_name, file_path, datalake_token):
    service_client = DataLakeServiceClient(account_url="{}://{}.dfs.core.windows.net".
                                           format("https", 'bmstorageaccount1'),
                                           credential=datalake_token)
    file_system_client = service_client.get_file_system_client('brickandmortar')
    directory_client = file_system_client.get_directory_client(file_path)
    file_client = directory_client.create_file(file_name)

    file_contents = json.dumps(file).encode('utf-8')

    file_client.append_data(data=file_contents, offset=0, length=len(file_contents))

    file_client.flush_data(len(file_contents))


# queue management

# Function to delete brand from queue.

def delete_brand_from_queue(queue_client, brand):
    delete_status = True
    while delete_status == True:
        messages = queue_client.receive_messages(messages_per_page=32, visibility_timeout=2)
        for msg_batch in messages.by_page():
            for msg in msg_batch:
                if brand == msg.content:
                    queue_client.delete_message(msg.id, msg.pop_receipt)
                    delete_status = False
                    break


# form kubernetes

def receive_all_messeages(queue_client, delete_status=False):
    message_list = []
    properties = queue_client.get_queue_properties()
    msg_count = properties.approximate_message_count
    if msg_count > 0:
        message_list = []
        messages = queue_client.receive_messages(messages_per_page=32, visibility_timeout=2)
        for msg_batch in messages.by_page():
            for msg in msg_batch:
                message_list.append(msg.content)
                if delete_status == True:
                    queue_client.delete_message(msg.id, msg.pop_receipt)
        message_list = list(dict.fromkeys(message_list))
    return message_list


def send_messages_to_queue(queue_client, queue_list):
    for i in range(0, len(queue_list)):
        message = queue_list[i]
        queue_client.send_message(message)


def brand_add_to_the_queue(queue_client1, queue_client2, queue_client3):
    pending_brands = receive_all_messeages(queue_client=queue_client1,
                                           delete_status=True)  # need to delete
    to_run_brands = receive_all_messeages(queue_client=queue_client2, delete_status=True)  # need to delete
    running_brands = receive_all_messeages(queue_client=queue_client3)

    to_run_new_brands = to_run_brands + pending_brands
    to_run_new_brands = list(dict.fromkeys(to_run_new_brands))

    to_run_messages = [x for x in to_run_new_brands if x not in set(running_brands)]
    send_messages_to_queue(queue_client=queue_client2, queue_list=to_run_messages)

    pending_messages = [x for x in to_run_new_brands if x in set(running_brands)]
    send_messages_to_queue(queue_client=queue_client1, queue_list=pending_messages)


def get_record_id(x):
    dictionary = {item[0]: item[1] for item in x}
    return min([k for k, v in dictionary.items() if v == min(dictionary.values())])


def get_store_user_ids(x):
    dict_list = [{item[1]: item[0]} for item in x]
    all_keys = set.union(*[set(dictionary.keys()) for dictionary in dict_list])
    return {k: list(set([d[k] for d in dict_list if k in d.keys()])) for k in all_keys}


def get_mode(x):
    if len(x) > 0:
        return (max(set(x), key=x.count))
    else:
        return (None)


def array_get_mode(x):
    x = [row for row in x if any([True if val is not None else False for val in row])]
    if len(x) > 0:
        return list(Counter(x).most_common()[0][0])
    else:
        return [None, None]


def get_unique_values(x):
    return list(set(x))


def all_true(x):
    if len(x) > 0:
        return all(x)
    else:
        return None


def any_true(x):
    if len(x) > 0:
        return any(x)
    else:
        return None


# def flatten_lists(x):
#     if len(x) > 0:
#         return list(set([item for sublist in x for item in sublist]))
#     else:
#         return None

def flatten_lists(x):
    if len(x) > 0:
        return list(set([item for sublist in x for item in (sublist if isinstance(sublist, list) else [sublist])]))
    else:
        return None


def row_to_list(x):
    if len(x) > 0:
        return [item for item in x]
    else:
        return None


def recent_values(x):
    return [val for val in {row[1]: row[0] for row in x}.values() if val]


def most_populated(x):
    sizes = [sum([True if item else False for item in row]) for row in x]
    max_size = max(sizes)
    inds = [i for i, j in enumerate(sizes) if j == max_size]

    return [x[i] for i in inds]


def am_status(x):
    x = [item for item in x if item['UnsubDate']]
    if len(x) > 0:
        return max(x, key=lambda y: y['UnsubDate'])['AM']
    else:
        return None


def remove_email_plus(x):
    if x is not None:
        if ('+' in x) and ('@' in x):
            return x.split('+', maxsplit=1)[0] + '@' + x.split('@', maxsplit=1)[1]
        else:
            return x
    else:
        return x


def get_dataframe_count(data_df):
    data_df_count = 0  # Default value
    try:
        if data_df is not None:
            count_result = data_df.count()

            if isinstance(count_result, int):
                # If count_result is an integer, use it as the count
                data_df_count = count_result
            else:
                # Handle unexpected count result (e.g., if it's a Series or DataFrame)
                print("Unexpected count result:", count_result)
        else:
            # Handle the case where data_df is None
            print("data_df is None, cannot compute count")
        return data_df_count
    except Exception as e:
        print(str(e))
        return data_df_count


udf_string_get_mode = f.udf(get_mode, StringType())
udf_string_array_get_mode = f.udf(array_get_mode, ArrayType(StringType()))
udf_string_most_populated = f.udf(most_populated, ArrayType(ArrayType(StringType())))
udf_get_store_user_ids = f.udf(get_store_user_ids, MapType(StringType(), ArrayType(StringType())))
udf_get_unique_values = f.udf(get_unique_values, ArrayType(StringType()))
udf_all_true = f.udf(all_true, BooleanType())
udf_any_true = f.udf(any_true, BooleanType())
udf_string_flatten_lists = f.udf(flatten_lists, ArrayType(StringType()))
udf_list_row_to_list = f.udf(row_to_list, ArrayType(ArrayType(StringType())))
udf_min = f.udf(lambda x: min(x) if len(x) > 0 else None, TimestampType())
udf_AM_status = f.udf(am_status, BooleanType())
udf_remove_email_plus = f.udf(remove_email_plus, StringType())
udf_decimal_strp = f.udf(lambda x: x.strip('\.0') if type(x) == str else x)
udf_get_record_id = f.udf(get_record_id, StringType())
udf_timestamp_get_mode = f.udf(get_mode, TimestampType())
udf_double_array_get_mode = f.udf(array_get_mode, ArrayType(StringType()))
udf_recent_values = f.udf(recent_values, ArrayType(StringType()))
udf_combine_maps = f.udf(lambda x: {key: f[key] for f in x for key in f if f[key]}, MapType(StringType(), StringType()))


def filter_nulls(arr):
    return [x for x in arr if x is not None]


# Register UDF
filter_nulls_udf = udf(filter_nulls, ArrayType(StringType()))


# Apply the UDF to filter out nulls from the Tags array


# New ER udf

def sort_words(s):
    return ' '.join(sorted(s.split()))


sort_words_udf = f.udf(sort_words)
