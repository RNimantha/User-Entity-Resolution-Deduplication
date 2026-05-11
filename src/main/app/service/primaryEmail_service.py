import pyspark.sql.functions as f


class PrimaryEmail:
    def __init__(self, env, spark):
        self.env = env
        self.spark = spark

    @staticmethod
    def primary_email_identifier(groups):

        def identify_primary_emails(emails):
            if not emails:  # Handles None or empty list
                return None

            primary = []
            onlyvalid = []
            notprimary = []

            if len(emails) == 1:  # Single email, use it regardless of validity
                primary_email = emails[0]

            else:  # Multiple emails or possibly missing data
                for i in emails:
                    try:
                        b = i[0]
                        for x in groups.get(b, []):  # Use .get to handle missing keys
                            if i in x[0]:  # Check if email is in validity table
                                new_record = x
                                if (new_record[1] == 'Valid') and (new_record[2] is True):
                                    primary.append(i)
                                elif new_record[1] == 'Valid':
                                    onlyvalid.append(i)
                                else:
                                    notprimary.append(i)
                    except Exception as e:
                        print(f"Error processing email {i}: {e}")
                        notprimary.append(i)

                if primary:
                    primary_email = primary[0]
                elif onlyvalid:
                    primary_email = onlyvalid[0]
                elif notprimary:
                    primary_email = notprimary[0]
                else:
                    primary_email = None

            return primary_email

        return f.udf(identify_primary_emails)
