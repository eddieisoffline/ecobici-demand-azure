"""Cobertura de días en gold (ecobici.coverage), sin Spark."""
from datetime import date, timedelta

from ecobici.coverage import COMPLETE, MISSING, PARTIAL, day_coverage


def days(first, last):
    d, out = first, []
    while d <= last:
        out.append(d)
        d += timedelta(days=1)
    return out


def by_day(coverage):
    return {c.day: c for c in coverage}


def test_full_month_is_complete_except_the_last_day_without_the_next_month():
    september = days(date(2026, 9, 1), date(2026, 9, 30))
    cov = by_day(day_coverage(september, [], [], date(2026, 9, 1), date(2026, 9, 30)))
    assert {c.pickups_day for d, c in cov.items() if d.day < 30} == {COMPLETE}
    last = cov[date(2026, 9, 30)]  # sin el archivo de 2026-10, faltan los que llegan el 1
    assert (last.pickups_day, last.arrivals_day) == (PARTIAL, COMPLETE)


def test_cut_month_like_may_2024():
    # 2024-05 solo trae llegadas del 1 al 15 (EC-01); junio sí está completo.
    arrivals = days(date(2024, 5, 1), date(2024, 5, 15)) + days(date(2024, 6, 1),
                                                                date(2024, 6, 30))
    cov = by_day(day_coverage(arrivals, [], [], date(2024, 5, 1), date(2024, 6, 30)))
    assert cov[date(2024, 5, 14)].pickups_day == COMPLETE
    assert cov[date(2024, 5, 15)].pickups_day == PARTIAL     # no hay llegadas del 16
    assert cov[date(2024, 5, 16)].pickups_day == MISSING
    assert cov[date(2024, 5, 16)].arrivals_day == MISSING
    assert cov[date(2024, 5, 31)].pickups_day == PARTIAL     # llegan el 1 de junio
    assert cov[date(2024, 6, 1)].pickups_day == COMPLETE


def test_missing_month_like_february_2025():
    arrivals = days(date(2025, 1, 1), date(2025, 1, 31)) + days(date(2025, 3, 1),
                                                                date(2025, 3, 31))
    cov = by_day(day_coverage(arrivals, [], [], date(2025, 1, 1), date(2025, 3, 31)))
    assert cov[date(2025, 1, 31)].pickups_day == PARTIAL
    assert {cov[d].pickups_day for d in days(date(2025, 2, 1), date(2025, 2, 27))} == {MISSING}
    assert cov[date(2025, 2, 28)].pickups_day == PARTIAL     # los que llegan el 1 de marzo
    assert {cov[d].arrivals_day for d in days(date(2025, 2, 1), date(2025, 2, 28))} == {MISSING}


def test_untimed_trips_make_the_hourly_view_partial_only():
    # 2022-09: el 39 % sin hora (EC-02). Por día cuentan; por hora no.
    september = days(date(2022, 9, 1), date(2022, 10, 1))
    cov = by_day(day_coverage(september, [date(2022, 9, 10)], [date(2022, 9, 11)],
                              date(2022, 9, 1), date(2022, 9, 30)))
    sept10, sept11 = cov[date(2022, 9, 10)], cov[date(2022, 9, 11)]
    assert (sept10.pickups_day, sept10.pickups_hour, sept10.arrivals_hour) == (
        COMPLETE, PARTIAL, COMPLETE)
    assert (sept11.pickups_hour, sept11.arrivals_day, sept11.arrivals_hour) == (
        COMPLETE, COMPLETE, PARTIAL)


def test_range_is_inclusive_and_ordered():
    cov = day_coverage([], [], [], date(2026, 1, 30), date(2026, 2, 2))
    assert [c.day for c in cov] == days(date(2026, 1, 30), date(2026, 2, 2))
    assert {c.pickups_day for c in cov} == {MISSING}
