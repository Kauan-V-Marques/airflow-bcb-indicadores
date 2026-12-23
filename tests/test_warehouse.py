import pytest

from bcb_pipeline import warehouse


@pytest.fixture
def con():
    with warehouse.connect(":memory:") as connection:
        yield connection


def fill(con, ipca_months):
    warehouse.load(con, "ipca", [(f"{m}-01", "0.5") for m in ipca_months])
    warehouse.load(con, "selic_target", [("2025-12-01", "14"), ("2025-12-31", "15")])
    warehouse.load(con, "usd_brl", [("2025-12-01", "5"), ("2025-12-02", "6")])


YEAR = [f"2025-{m:02d}" for m in range(1, 13)]


def december(con):
    warehouse.build_mart(con)
    return con.execute(
        """SELECT selic_eom, usd_avg, ipca_12m, real_rate_12m
           FROM monthly_indicators WHERE month = '2025-12-01'"""
    ).fetchone()


def test_load_is_idempotent_and_applies_revisions(con):
    warehouse.load(con, "ipca", [("2026-01-01", "0.30")])
    warehouse.load(con, "ipca", [("2026-01-01", "0.33")])
    assert con.execute("SELECT count(*), max(value)::DOUBLE FROM observations").fetchone() == (
        1,
        0.33,
    )


def test_mart_values(con):
    fill(con, YEAR)
    selic, usd, ipca, real = december(con)
    expected = (1.005**12 - 1) * 100
    assert (selic, usd) == (15, 5.5)
    assert ipca == pytest.approx(expected)
    assert real == pytest.approx((1.15 / (1 + expected / 100) - 1) * 100)


def test_12_month_inflation_needs_12_months(con):
    fill(con, YEAR[1:])
    assert december(con)[2:] == (None, None)


def test_12_month_inflation_rejects_a_gap(con):
    fill(con, ["2024-12", *[m for m in YEAR if m != "2025-06"]])
    assert december(con)[2:] == (None, None)


def test_quality_accepts_good_data(con):
    fill(con, YEAR)
    warehouse.check(con)


def test_quality_reports_every_problem(con):
    warehouse.load(con, "ipca", [("2026-01-01", "55")])
    with pytest.raises(warehouse.QualityError) as error:
        warehouse.check(con)
    assert "ipca: 1 value(s) outside" in str(error.value)
    assert "usd_brl: no observations" in str(error.value)
