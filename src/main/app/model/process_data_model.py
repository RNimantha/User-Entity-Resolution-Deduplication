class ProcessDataModel:
    def __init__(self):
        self._first_name = 'FIRST_NAME'
        self._last_name = 'LAST_NAME'
        self._inferred_first_name = 'INFERRED_FIRST_NAME'
        self._inferred_last_name = 'INFERRED_LAST_NAME'
        self._email = 'EMAIL'
        self._email_two = 'EMAIL_TWO'
        self._email_three = 'EMAIL_THREE'
        self._phone = 'PHONE'
        self._phone_two = 'PHONE_TWO'
        self._phone_three = 'PHONE_THREE'
        self._street_address = 'STREET_ADDRESS'
        self._suburb = 'SUBURB'
        self._ip_address = 'IP_ADDRESS'
        self._postcode = 'POSTCODE'
        self._country = 'COUNTRY'
        self._company = 'COMPANY'
        self._accepts_marketing = 'ACCEPTS_MARKETING'
        self._tags = 'TAGS'
        self._latitude = 'LATITUDE'
        self._longitude = 'LONGITUDE'
        self._club = 'CLUB'
        self._gender = 'GENDER'
        self._inferred_gender = 'INFERRED_GENDER'
        self._business_id = 'BUSINESS_ID'
        self._vip = 'VIP'
        self._user_agent = 'USER_AGENT'
        self._state = 'STATE'
        self._full_name = 'FULL_NAME'
        self._title = 'TITLE'
        self._role = 'ROLE'
        self._language = 'LANGUAGE'
        self._club_active_status = 'CLUB_ACTIVE_STATUS'
        self._google_data_sheets_info = 'GOOGLE_DATA_SHEETS_INFO'
        self._industry = 'INDUSTRY'
        self._source = 'SOURCE'
        self._archive_reason = 'ARCHIVE_REASON'
        self._how_can_we_help_you = 'HOW_CAN_WE_HELP_YOU'
        self._dob = 'DOB'
        self._unsubscribe_reason = 'UNSUBSCRIBE_REASON'
        self._mailchimp_source = 'MAILCHIMP_SOURCE'
        self._web_id = 'WEB_ID'
        self._store_username = 'STORE_USERNAME'
        self._sub_date = 'SUB_DATE'
        self._tax_exempt = 'TAX_EXEMPT'

    def mail_chimp_attributes(self):
        attributes = [
            self._first_name, self._last_name, self._inferred_first_name, self._inferred_last_name, self._email,
            self._email_two, self._email_three, self._phone, self._phone_two, self._phone_three, self._street_address,
            self._suburb, self._ip_address, self._postcode, self._country, self._company, self._accepts_marketing,
            self._tags, self._latitude, self._longitude, self._club, self._gender, self._inferred_gender,
            self._business_id, self._vip, self._user_agent, self._state, self._full_name, self._title, self._role,
            self._language, self._club_active_status, self._google_data_sheets_info, self._industry, self._source,
            self._archive_reason, self._how_can_we_help_you, self._dob, self._unsubscribe_reason,
            self._mailchimp_source,
            self._web_id, self._store_username, self._sub_date, self._tax_exempt
        ]
        return attributes

    def email_columns(self):
        email_columns = [self._email, self._email_two, self._email_three]
        return email_columns

    def name_columns(self):
        name_columns = [self._first_name, self._last_name, self._inferred_first_name, self._inferred_last_name]
        return name_columns

    def phone_columns(self):
        phone_columns = [self._phone, self._phone_two, self._phone_three]
        return phone_columns
