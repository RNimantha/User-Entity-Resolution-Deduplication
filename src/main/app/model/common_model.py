class CommonModel:
    def __init__(self):
        self._email = 'EMAIL'
        self._emails = 'EMAILS'
        self._primary_email = 'PRIMARY_EMAIL'
        self.email_validity = 'EMAIL_VALIDITY'
        self._primary_email_validity = 'PRIMARY_EMAIL_VALIDITY'
        self._userid = 'USER_ID'
        self._postcode = 'POSTCODE'
        self._updated_timestamp = 'UPDATED_TIMESTAMP'
        self._latitude = 'LATITUDE'
        self._longitude = 'LONGITUDE'
        self._latlon = 'LATLON'
        self._location = 'LOCATION'
        self._address_line_two = 'ADDRESS_LINE_TWO'
        self._state = 'STATE'
        self._country = 'COUNTRY'
        self._first_name = 'FIRST_NAME'
        self._last_name = 'LAST_NAME'

    def get_email(self):
        return self._email

    def get_primary_email(self):
        return self._primary_email

    def get_email_validity(self):
        return self.email_validity

    def get_primary_email_validity(self):
        return self._primary_email_validity

    def get_emails(self):
        return self._emails

    def get_postcode(self):
        return self._postcode

    def get_userid(self):
        return self._userid

    def get_updated_timestamp(self):
        return self._updated_timestamp

    def get_latitude(self):
        return self._latitude

    def get_longitude(self):
        return self._longitude

    def get_latlon(self):
        return self._latlon

    def get_location(self):
        return self._location

    def get_address_line_two(self):
        return self._address_line_two

    def get_state(self):
        return self._state

    def get_country(self):
        return self._country

    def check_null_columns(self):
        col = [self._email, self._first_name, self._last_name]
        return col
