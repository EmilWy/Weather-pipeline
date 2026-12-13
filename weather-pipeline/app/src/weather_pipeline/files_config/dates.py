import pendulum
 
CURRENT_DATE = pendulum.now("Europe/Warsaw")
CURRENT_YEAR = pendulum.now("Europe/Warsaw").year
CURRENT_MONTH = pendulum.now("Europe/Warsaw").month

TIMEZONE = "Europe/Warsaw"
START_YEAR = 2001


def get_current_dates():

    current_date = pendulum.now(TIMEZONE)

    historical_end = current_date.subtract(days=7)

    return {
        "CURRENT_DATE": current_date,
        "CURRENT_YEAR": current_date.year,
        "CURRENT_MONTH": current_date.month,
        "CURRENT_DAY": current_date.day,

        "START_YEAR": START_YEAR,
        "END_YEAR": historical_end.year,

        "END_OF_HISTORICAL_DATE": historical_end.date(),
        "END_OF_HISTORICAL_YEAR": historical_end.year,
        "END_OF_HISTORICAL_MONTH": historical_end.month,
        "END_OF_HISTORICAL_DAY": historical_end.day,
    }
