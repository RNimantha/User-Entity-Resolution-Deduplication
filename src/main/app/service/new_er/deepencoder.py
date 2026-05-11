from sklearn.feature_extraction.text import HashingVectorizer
from tensorflow.keras.models import Model
from tensorflow.keras.layers import Input, Dense
from tensorflow.keras.optimizers import Adam
from pyspark.sql import Column


class TextAutoencoder:
    def __init__(self, dataset_size=None):
        """
        Initialize the text autoencoder.

        Args:
            dataset_size (int): Number of rows in the dataset
            n_features (int): Optional override for number of features
        """
        self.n_features, self.encoding_dim = self._determine_n_features(dataset_size)
        self.vectorizer = HashingVectorizer(n_features=self.n_features, norm='l2')
        self.autoencoder = None
        self.encoder_model = None

    def _determine_n_features(self, n_rows):
        """Determine number of features based on dataset size."""
        if n_rows is None:
            n_features = 1000
            input_dim = 50
            return n_features, input_dim

        if n_rows < 10000:
            n_features = 1000
            input_dim = 50
            return n_features, input_dim
        elif 10000 <= n_rows <= 100000:
            n_features = 3500
            input_dim = 75
            return n_features, input_dim
        elif n_rows > 1000000:
            n_features = 55000
            input_dim = 200
            return n_features, input_dim

    def vectorize_text(self, text_series):
        """Convert text data to numerical features."""
        return self.vectorizer.fit_transform(text_series).toarray()

    def build_autoencoder(self):
        """Build the autoencoder model."""
        encoding_dim = self.encoding_dim
        input_dim = self.n_features
        input_layer = Input(shape=(input_dim,))
        encoder = Dense(encoding_dim, activation='relu')(input_layer)
        decoder = Dense(input_dim, activation='sigmoid')(encoder)

        self.autoencoder = Model(inputs=input_layer, outputs=decoder)
        self.autoencoder.compile(optimizer=Adam(0.001), loss='mse')

        self.encoder_model = Model(inputs=input_layer, outputs=encoder)
        return self.autoencoder

    def train(self, X, epochs=20, batch_size=64, validation_split=0.2):
        """Train the autoencoder."""
        if self.autoencoder is None:
            self.build_autoencoder()

        history = self.autoencoder.fit(
            X, X,
            epochs=epochs,
            batch_size=batch_size,
            validation_split=validation_split,
            verbose=0
        )
        return history

    def get_embeddings(self, X):
        """Generate embeddings using the trained encoder."""
        if self.encoder_model is None:
            raise ValueError("Model not trained yet. Call train() first.")
        return self.encoder_model.predict(X)

    def vectorize_text(self, text_series):
        """Convert text data to numerical features."""
        if isinstance(text_series, Column):
            text_series = text_series.collect()
            text_series = [row[0] for row in text_series]
        elif hasattr(text_series, "toPandas"):
            text_series = text_series.toPandas()

        return self.vectorizer.fit_transform(text_series).toarray()

    def process_text(self, df, **train_kwargs):
        """Complete processing pipeline."""
        text_series = df.select('COMBINED').rdd.flatMap(lambda x: x).collect()
        X = self.vectorize_text(text_series)
        self.build_autoencoder()
        self.train(X, **train_kwargs)
        return self.get_embeddings(X)
