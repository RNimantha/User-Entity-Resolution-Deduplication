from tensorflow.keras.layers import Input, Dense
from tensorflow.keras.models import Model
from tensorflow.keras.optimizers import Adam
import numpy as np
import pandas as pd
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               DoubleType, ArrayType, FloatType, LongType)
from pyspark.ml.feature import HashingTF, IDF, Normalizer, MinHashLSH, Tokenizer, StopWordsRemover
from pyspark.ml.linalg import Vectors, VectorUDT
from pyspark.ml import Pipeline


class EmbeddingModel:
    """Handles Autoencoder training and embedding generation."""

    def __init__(self, spark, env, input_dim, encoding_dim=50, learning_rate=0.001):
        self.spark = spark
        self.env = env
        self.input_dim = input_dim
        self.encoding_dim = encoding_dim
        self.learning_rate = learning_rate
        self.autoencoder = None
        self.encoder_model = None

    def build_model(self):
        input_layer = Input(shape=(self.input_dim,))
        encoder = Dense(self.encoding_dim, activation='relu')(input_layer)
        decoder = Dense(self.input_dim, activation='sigmoid')(encoder)

        self.autoencoder = Model(inputs=input_layer, outputs=decoder)
        self.autoencoder.compile(optimizer=Adam(self.learning_rate), loss='mse')
        self.encoder_model = Model(inputs=input_layer, outputs=encoder)
        print("Autoencoder model built.")

    def train(self, X_train_np: np.ndarray, epochs=20, batch_size=64, validation_split=0.2):
        """Trains the autoencoder model."""
        if self.autoencoder is None:
            self.build_model()

        print(f"Starting Autoencoder training with input shape: {X_train_np.shape}")
        self.autoencoder.fit(X_train_np, X_train_np,
                             epochs=epochs,
                             batch_size=batch_size,
                             validation_split=validation_split,
                             verbose=1)  # Show progress
        print("Autoencoder training finished.")

    def generate_embeddings(self, df, features_col="hashed_features"):
        """Applies the trained encoder model to generate embeddings using a Pandas UDF."""
        if self.encoder_model is None:
            raise ValueError("Encoder model is not trained or built.")

        # Broadcast the trained Keras model's weights
        broadcasted_weights = self.__spark.sparkContext.broadcast(self.encoder_model.get_weights())

        # Define schema for the UDF output
        embed_schema = StructType([StructField("embeddings", VectorUDT())])

        # Create the Pandas UDF (Scalar Iterator variation for efficiency)
        @F.pandas_udf(embed_schema, F.PandasUDFType.SCALAR_ITER)
        def predict_embeddings_udf(iterator):
            # Rebuild the model structure on each worker
            input_layer_p = Input(shape=(self.input_dim,))
            encoder_p = Dense(self.encoding_dim, activation='relu')(input_layer_p)
            local_encoder_model = Model(inputs=input_layer_p, outputs=encoder_p)

            # Load the broadcasted weights
            local_encoder_model.set_weights(broadcasted_weights.value)

            for batch in iterator:
                # Ensure the input is a dense numpy array
                features_stacked = np.vstack(batch[features_col].apply(lambda v: v.toArray()).values)
                if features_stacked.shape[0] > 0:
                    embeddings_np = local_encoder_model.predict(features_stacked)
                    # Convert numpy arrays back to Spark Vectors
                    embeddings_vectors = [Vectors.dense(row) for row in embeddings_np]
                    yield pd.DataFrame(embeddings_vectors, columns=["embeddings"])
                else:
                    # Handle empty partitions if necessary
                    yield pd.DataFrame(columns=["embeddings"])

        print("Generating embeddings using Pandas UDF...")
        # Select only necessary columns for the UDF
        # Important: Caching the input DataFrame before UDF call can help if it's reused
        df_with_embeddings = df.select("record_id", features_col).withColumn(
            "embeddings", predict_embeddings_udf(F.struct(F.col(features_col)))
        )
        # Join back with the original DataFrame
        result_df = df.join(df_with_embeddings.select("record_id", "embeddings"), "record_id")
        print("Embeddings generated.")
        return result_df
