from pyspark.sql.functions import col, collect_set, array_distinct, struct, lit
from pyspark.sql.types import StructType, StructField, StringType, ArrayType, LongType
import pandas as pd
import numpy as np
from collections import Counter

class SparkDeduplicator:
    def __init__(self, spark, spark_df, final_matches):
        """
        spark_df: PySpark DataFrame
        final_matches: list of (i, j) tuples (row indexes in DataFrame)
        """
        self.df = spark_df
        self.final_matches = final_matches
        self.spark = spark

    def run(self):
        # Step 1: Collect indexed rows for reference
        indexed_df = self.df.rdd.zipWithIndex().map(lambda x: (x[1], x[0].asDict()))
        indexed_dict = indexed_df.collectAsMap()

        # Step 2: Union-Find Setup
        parent = list(range(len(indexed_dict)))

        def find(u):
            while parent[u] != u:
                parent[u] = parent[parent[u]]
                u = parent[u]
            return u

        def union(u, v):
            u_root = find(u)
            v_root = find(v)
            if u_root != v_root:
                parent[v_root] = u_root

        for u, v in self.final_matches:
            union(u, v)

        group_map = {}
        for idx in range(len(parent)):
            leader = find(idx)
            group_map.setdefault(leader, []).append(idx)

        # Step 3: Convert group map to rows for Spark DataFrame
        grouped_data = []
        for leader, members in group_map.items():
            records = [indexed_dict[i] for i in members]

            try:
                best_leader = min(
                    (r for r in records if pd.to_numeric(r.get("USER_ID", ""), errors="coerce") is not None),
                    key=lambda x: pd.to_numeric(x.get("USER_ID", float("inf")), errors="coerce")
                )
            except ValueError:
                best_leader = records[0]  # fallback

            # Copy all fields from the best leader
            record = best_leader.copy()

            # Add merged fields if you want them
            record["EMAILS"] = list({r["EMAIL"] for r in records if isinstance(r.get("EMAIL"), str) and "@" in r["EMAIL"]})
            non_null_emails = [r["EMAIL"] for r in records if isinstance(r.get("EMAIL"), str) and "@" in r["EMAIL"]]
            if non_null_emails:
                email_counts = Counter(non_null_emails)
                most_common_email = email_counts.most_common(1)[0][0]
                record["EMAIL"] = most_common_email
            else:
                record["EMAIL"] = None
            record["USER_IDS"] = list({r["USER_ID"] for r in records})
            record["DATA_SOURCS"] = [r["DATA_SOURCE"] for r in records]
            record["EMAILS_LIST"] = [r["EMAIL"] for r in records if isinstance(r.get("EMAIL"), str) and "@" in r["EMAIL"]]
            record["MERGED_USER_ID_LIST"] = [r["USER_ID"] for r in records]
            

            grouped_data.append(record)

        # Step 4: Convert back to Spark DataFrame
        final_df = self.spark.createDataFrame(pd.DataFrame(grouped_data))
        print(f"Final deduplicated records: {final_df.count()}")
        return final_df
