class ClientsModel:
    def __init__(self, env, brand):
        self.env = env

    @staticmethod
    def f_last_attributes():
        core_attributes = [
            'IPAddress', 'UserAgent', 'StreetAddress', 'Suburb', 'Postcode',
            'State', 'Country', 'FullName', 'Title', 'FirstName', 'LastName',
            'FirstInitial', 'LastInitial', 'InferredFirstName', 'InferredLastName',
            'Email', 'Company', 'Role', 'Phone', 'Language', 'AcceptsMarketing',
            'Latitude', 'Longitude', 'Tags', 'VIP', 'Club', 'Gender',
            'InferredGender', 'BusinessID', 'CompositeKey']

        return core_attributes

