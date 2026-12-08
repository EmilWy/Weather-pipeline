import pendulum

CURRENT_DATE = pendulum.now("Europe/Warsaw")
CURRENT_YEAR = pendulum.now("Europe/Warsaw").year
CURRENT_MONTH = pendulum.now("Europe/Warsaw").month

START_YEAR = 2001
END_YEAR = CURRENT_YEAR - 1

END_OF_HISTORICAL_YEAR = CURRENT_DATE.subtract(days=7).year 
END_OF_HISTORICAL_MONTH = CURRENT_DATE.subtract(days=7).month
END_OF_HISTORICAL_DAY = CURRENT_DATE.subtract(days=7).day

