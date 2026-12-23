from datetime import date

import pytest
import requests

from bcb_pipeline import client


class Response:
    def __init__(self, status, payload=None):
        self.status_code, self.payload = status, payload

    def raise_for_status(self):
        if self.status_code >= 400:
            raise requests.HTTPError(str(self.status_code))

    def json(self):
        return self.payload


class Session:
    def __init__(self, *answers):
        self.answers, self.calls = list(answers), []

    def get(self, url, params, timeout):
        self.calls.append(params)
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


ROW = {"data": "02/01/2026", "valor": "5.4321"}
DAY = (date(2026, 1, 1), date(2026, 1, 31))


def test_windows_cover_the_period_without_overlap():
    result = client.windows(date(2000, 1, 1), date(2026, 1, 1))
    assert result[0][0] == date(2000, 1, 1) and result[-1][1] == date(2026, 1, 1)
    for (_, previous_end), (next_start, _) in zip(result, result[1:], strict=False):
        assert (next_start - previous_end).days == 1


def test_windows_reject_inverted_period():
    with pytest.raises(ValueError):
        client.windows(date(2026, 1, 2), date(2026, 1, 1))


def test_parse_uses_day_month_order():
    assert client.parse([ROW]) == [("2026-01-02", "5.4321")]


def test_retries_server_errors_and_timeouts():
    session = Session(Response(503), requests.Timeout(), Response(200, [ROW]))
    assert client.fetch(1, *DAY, session=session, wait=0) == [("2026-01-02", "5.4321")]
    assert len(session.calls) == 3


def html_page():
    response = requests.Response()
    response.status_code, response._content = 200, b"<html>Service unavailable</html>"
    return response


def test_retries_a_success_status_without_json():
    session = Session(html_page(), Response(200, [ROW]))
    assert client.fetch(1, *DAY, session=session, wait=0) == [("2026-01-02", "5.4321")]


def test_reports_the_series_when_json_never_comes():
    with pytest.raises(RuntimeError, match="SGS series 1 failed after 2 attempts"):
        client.fetch(1, *DAY, session=Session(html_page(), html_page()), retries=1, wait=0)


def test_gives_up_after_the_last_retry():
    with pytest.raises(RuntimeError, match="after 2 attempts"):
        client.fetch(1, *DAY, session=Session(Response(500), Response(500)), retries=1, wait=0)


def test_client_errors_are_not_retried():
    session = Session(Response(400))
    with pytest.raises(requests.HTTPError):
        client.fetch(1, *DAY, session=session, wait=0)
    assert len(session.calls) == 1


def test_404_means_no_data_and_outside_dates_are_dropped():
    assert client.fetch(1, *DAY, session=Session(Response(404)), wait=0) == []
    late = {"data": "01/02/2026", "valor": "5"}
    assert client.fetch(1, *DAY, session=Session(Response(200, [ROW, late])), wait=0) == [
        ("2026-01-02", "5.4321")
    ]
