class ClientSchemaModel:

    def __init__(self):
        self.name = "ORIGINAL_NAME"
        self.serve_type = "SERVE_TYPE"
        self.analysis_type = "ANALYSIS_TYPE"

    def get_client_schema_model_attributes(self):
        attributes = [self.name, self.serve_type, self.analysis_type]
        return attributes