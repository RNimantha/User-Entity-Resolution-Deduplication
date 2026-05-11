import numpy as np


class DeepSemanticMatcher:
    def __init__(self, spark_df):
        """
        spark_df: PySpark DataFrame with columns ['email', 'phone']
        """
        self.df = spark_df
        self.df_rows = self._collect_rows_to_dict()

    def _collect_rows_to_dict(self):
        """
        Collect the required columns and rows as a dict: {index: {'email': ..., 'phone': ...}}
        """
        collected = self.df.select('EMAIL', 'PHONE').rdd.zipWithIndex().map(lambda x: (x[1], x[0])).collect()
        return {idx: row.asDict() for idx, row in collected}

    def strict_match(self, idx1, idx2):
        """Apply strict rules using pre-collected data"""
        row1 = self.df_rows[idx1]
        row2 = self.df_rows[idx2]

        # # 1. Email check
        # email1 = row1.get('EMAIL')
        # email2 = row2.get('EMAIL')
        # if email1 and email2:
        #     if email1.strip().lower() != email2.strip().lower():
        #         return False

        # 2. Phone check
        phone1 = row1.get('PHONE')
        phone2 = row2.get('PHONE')
        if phone1 and phone2:
            if str(phone1).strip() == str(phone2).strip():
                return True

        return True

    def match(self, embeddings, candidate_pairs):
        """
        embeddings: list of embedding vectors
        candidate_pairs: set of (i, j) tuples
        return: list of final matches
        """
        final_matches = []

        for i, j in candidate_pairs:
            emb_i = embeddings[i]
            emb_j = embeddings[j]

            # Cosine similarity
            cosine_sim = np.dot(emb_i, emb_j) / (np.linalg.norm(emb_i) * np.linalg.norm(emb_j))

            if cosine_sim > 0.95:
                if self.strict_match(i, j):
                    final_matches.append((i, j))

        return final_matches
