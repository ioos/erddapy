"""Test URL handling."""

import io

import pytest
import requests

from erddapy.core.url import (
    _sort_url,
    check_url_response,
    quote_url,
    urlopen,
)


@pytest.mark.web
@pytest.mark.vcr
def test_urlopen():
    """Assure that urlopen is always a BytesIO object."""
    url = "https://standards.sensors.ioos.us/erddap/tabledap/"
    ret = urlopen(url)
    assert isinstance(ret, io.BytesIO)


@pytest.mark.web
@pytest.mark.vcr
def test_unquoted_urlopen():
    """Assure that urlopen can load unquoted URLs."""
    url = "https://standards.sensors.ioos.us/erddap/tabledap/org_cormp_cap2.htmlTable?crs&time>=2000-03-23T00:00:00Z&time<=2000-03-30T15:08:00Z"
    ret = urlopen(url, quote=True)
    assert isinstance(ret, io.BytesIO)


@pytest.mark.web
@pytest.mark.vcr
def test_quoted_urlopen():
    """Assure that urlopen can load quoted URLs."""
    url = "https://standards.sensors.ioos.us/erddap/tabledap/org_cormp_cap2.htmlTable?crs&time%3E=2000-03-23T00%3A00%3A00Z&time%3C=2000-03-30T15%3A08%3A00Z"
    ret = urlopen(url, quote=False)
    assert isinstance(ret, io.BytesIO)
    # Unquoted URLs may work, but quoted cannot be quoted again and must fail.
    with pytest.raises(requests.HTTPError):
        urlopen(url, quote=True)


@pytest.mark.web
@pytest.mark.vcr
def test_urlopen_raise():
    """Assure that urlopen will raise for bad URLs."""
    url = "https://httpbin.org/status/404"
    with pytest.raises(requests.HTTPError):
        urlopen(url)


@pytest.mark.web
@pytest.mark.vcr
def test_check_url_response():
    """Test if a bad request returns HTTPError."""
    bad_request = (
        "https://standards.sensors.ioos.us/erddap/tabledap/"
        "org_cormp_cap2.htmlTable?"
        "time,"
        "&time>=2017-08-29T00:00:00Z"
        "&time<=2015-09-05T19:00:00Z"
    )
    with pytest.raises(requests.HTTPError):
        check_url_response(bad_request)


def test__sort_url():
    """Test _sort_url with defined variable and constraints."""
    url = "https://erddap.sensors.ioos.us/erddap/tabledap/amelia_20180501t0000.nc?time,temperature&time>1525737600.0&time<=1526245200.0&latitude>=36&latitude<=38&longitude>=-76&longitude!=-73"
    expected = "https://erddap.sensors.ioos.us/erddap/tabledap/amelia_20180501t0000.nc?temperature,time&latitude<=38&latitude>=36&longitude!=-73&longitude>=-76&time<=1526245200.0&time>1525737600.0"
    assert _sort_url(url) == expected


def test__sort_url_variables_only():
    """Test _sort_url with undefined constraints."""
    url = "https://erddap.sensors.ioos.us/erddap/tabledap/amelia_20180501t0000.nc?&time>=1525737600.0&time<=1526245200.0&latitude>=36&latitude<=38&longitude>=-76&longitude<=-73&distinct()"
    expected = "https://erddap.sensors.ioos.us/erddap/tabledap/amelia_20180501t0000.nc?&distinct()&latitude<=38&latitude>=36&longitude<=-73&longitude>=-76&time<=1526245200.0&time>=1525737600.0"
    assert _sort_url(url) == expected


def test__sort_url_constraints_only():
    """Test _sort_url with undefined variables."""
    url = "https://erddap.sensors.ioos.us/erddap/tabledap/amelia_20180501t0000.nc?time,temperature"
    expected = "https://erddap.sensors.ioos.us/erddap/tabledap/amelia_20180501t0000.nc?temperature,time"
    assert _sort_url(url) == expected


def test__sort_url_undefined_query():
    """Test _sort_url with undefined query."""
    url = "https://erddap.sensors.ioos.us/erddap/tabledap/amelia_20180501t0000.nc?"
    assert _sort_url(url) == url


def test_quoting():
    """Test quoting query params for ERDDAP 2.23."""
    url = (
        "https://opendap.co-ops.nos.noaa.gov/erddap/tabledap/"
        "IOOS_Hourly_Height_Verified_Water_Level.csvp?"
        "WL_VALUE,"
        "time&"
        'DATUM="MSL"&'
        'BEGIN_DATE="20161004"&'
        'END_DATE="20161004"&'
        'STATION_ID="8729840"'
    )
    data = urlopen(url, requests_kwargs={"timeout": 120})
    assert data is not None


def test_quote_url_question_mark_in_constraint():
    """A `?` in a constraint, like in a regex, must be quoted too."""
    base = "https://standards.sensors.ioos.us/erddap/tabledap/dataset.csv"
    url = quote_url(f'{base}?time&station=~"(a|b)?c"')
    assert url == f"{base}?time%26station%3D~%22%28a%7Cb%29%3Fc%22"
