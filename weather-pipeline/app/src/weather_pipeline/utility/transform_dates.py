import pendulum


def transform_date(year:int, month:int | None=None, day:int | None=None,) -> dict:

    if day is not None and month is None:
        raise ValueError("Day requires month")

    if month is None and day is not None:
        raise ValueError("Day requires month")

    if day is not None:
        start = pendulum.datetime(year, month, day, tz="Europe/Warsaw")
        end = start

    elif month is not None:
        start = pendulum.datetime(year, month, 1, tz="Europe/Warsaw")
        end = start.add(months=1).subtract(days=1)

    else:
        start = pendulum.datetime(year, 1, 1, tz="Europe/Warsaw")
        end = pendulum.datetime(year, 12, 31, tz="Europe/Warsaw")

    return {
        "date_start_str": start.format("YYYY-MM-DD"),
        "date_end_str": end.format("YYYY-MM-DD"),
        "date_start_datetime_UTC": start.date(),
        "date_end_datetime_UTC": end.date(),
    }