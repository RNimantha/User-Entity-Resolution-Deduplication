import re
from datasketch import MinHash, MinHashLSH
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType
from pyspark.sql import Row


class MinHashLSHBlocker:
    def __init__(self, threshold=0.9, num_perm=128):
        self.threshold = threshold
        self.num_perm = num_perm
        self.lsh = MinHashLSH(threshold=self.threshold, num_perm=self.num_perm)
        self.candidate_pairs = set()

    def normalize_name(self, name):
        name = name.lower()
        name = re.sub(r'[^a-z ]', '', name)
        return ' '.join(sorted(name.split()))

    def get_minhash(self, text):
        m = MinHash(num_perm=self.num_perm)
        for word in text.split():
            m.update(word.encode('utf8'))
        return m

    def block(self, spark_df):
        # Normalize names
        normalize_udf = udf(self.normalize_name, StringType())
        df_with_normalized = spark_df.withColumn('NORMALIZED_NAME', normalize_udf(spark_df['FULL_NAME']))

        # Convert to local Pandas-like format for MinHash operations
        rows = df_with_normalized.select('NORMALIZED_NAME').rdd.map(lambda r: r['NORMALIZED_NAME']).collect()

        minhashes = []
        for text in rows:
            m = self.get_minhash(text)
            minhashes.append(m)

        # Insert into LSH index
        for i, m in enumerate(minhashes):
            self.lsh.insert(i, m)

        # Query similar pairs
        for i, m in enumerate(minhashes):
            similar = self.lsh.query(m)
            for j in similar:
                if i < j:
                    self.candidate_pairs.add((i, j))

        return self.candidate_pairs
