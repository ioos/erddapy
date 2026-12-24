"""URL handling."""

import copy
import datetime as dt
import functools
import io
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, BinaryIO
from urllib import parse

import requests
from pandas import to_datetime

if TYPE_CHECKING:
    from xarray.backends.common import T_PathFileOrDataStore


def _is_netcdf(url: str) -> bool:
    """Check if it .nc .ncCF, or ncCFMA URL.

    Parameters
    ----------
    url : str or unicode
        ERDDAP netcdf-like URL

    Returns
    -------
    isnetcdf : bool
        True is `url` can be opened by xarray otherwise False.

    """
    isnetcdf = False
    if any(
        ext in url for ext in (".nc?", ".ncCF?", ".ncCFMA?")
    ) or url.endswith(
        (".nc", ".ncCF", ".ncCFMA"),
    ):
        isnetcdf = True
    return isnetcdf


def _is_url(url: "T_PathFileOrDataStore") -> bool:
    """Check if it is a valid ERDDAP URL.

    Parameters
    ----------
    url : str or unicode
        ERDDAP netcdf-like URL

    Returns
    -------
    isurl : bool
        True is `url` is a valid ERDDAP URL otherwise False.

    """
    isurl = False
    if not isinstance(url, str):
        return False
    if url.startswith(("http://", "https://")) and "/erddap" in url:
        isurl = True
    return isurl


def quote_url(url: str) -> str:
    """Quote URL args for modern ERDDAP servers."""
    # No idea why csv must be quoted in 2.23 but ncCF doesn't :-/
    do_not_quote = ["/erddap/search/", "ncCF"]
    if any(True for string in do_not_quote if string in url):
        return url
    # We should always quote some queries.
    if "?" in url:
        base, unquoted = url.split("?")
        url = f"{base}?{parse.quote_plus(unquoted)}"
    return url


def _sort_url(url: str) -> str:
    """Return a URL with sorted variables and constraints for hashing."""
    parts = parse.urlparse(url)
    if parts.query:
        query = parts.query.split("&", maxsplit=1)
        if len(query) == 1:
            variables = parts.query
            constraints = ""
        else:
            variables, constraints = parts.query.split("&", maxsplit=1)
        sorted_variables = ",".join(sorted(variables.split(",")))
        sorted_query = OrderedDict(
            sorted(dict(parse.parse_qsl(constraints)).items()),
        )
        sorted_query_str = parse.unquote(parse.urlencode(sorted_query))
        sorted_url = f"{parts.scheme}://{parts.netloc}{parts.path}?{parts.params}{sorted_variables}&{sorted_query_str}{parts.fragment}"
    else:
        sorted_url = url
    return sorted_url.strip("&")


def _clean_response(response: str) -> str:
    """Allow for `ext` or `.ext` format.

    Users can, for example, use either `.csv` or `csv` in the response kwarg.

    """
    return response.lstrip(".")


@functools.lru_cache(maxsize=128)
def _urlopen(url: str, auth: tuple | None = None, **kwargs: Any) -> BinaryIO:
    timeout = kwargs.pop("timeout", 60)
    response = requests.get(
        url,
        allow_redirects=True,
        auth=auth,
        timeout=timeout,
        **kwargs,
    )
    try:
        response.raise_for_status()
    except requests.exceptions.HTTPError as err:
        msg = str(response.content.decode())
        raise requests.exceptions.HTTPError(msg) from err
    return io.BytesIO(response.content)


def urlopen(
    url: str,
    *,
    quote: bool = True,
    requests_kwargs: dict | None = None,
) -> BinaryIO:
    """Thin wrapper around requests get content.

    See requests.get docs for the `params` and `kwargs` options.

    """
    # This is a horrible hack to work around opendap.co-ops.nos.noaa.gov.
    # The co-ops serve require variable in a specific order to work.
    date_string = ("BEGIN_DATE", "END_DATE")
    if "opendap.co-ops.nos.noaa.gov" in url:
        dates, base = [], []
        for part in url.split("&"):
            if part.startswith(date_string):
                dates.append(part)
            else:
                base.append(part)
        url = "&".join(base + dates)

    if requests_kwargs is None:
        requests_kwargs = {}
    if quote:
        url = quote_url(url)
    data = _urlopen(url, **requests_kwargs)
    data.seek(0)
    return data


def check_url_response(url: str, **kwargs: Any) -> str:
    """Shortcut to `raise_for_status` instead of fetching the whole content.

    One should only use this is passing URLs that are known to work is
    necessary. Otherwise let it fail later and avoid fetching the head.

    """
    timeout = kwargs.pop("timeout", 10)
    r = requests.head(url, timeout=timeout, **kwargs)
    r.raise_for_status()
    return url


def _distinct(url: str, *, distinct: bool = False) -> str:
    """Sort all of the rows in the results table.

    Starting with the first requested variable,
    then using the second requested variable if the first variable has a tie,
    then remove all non-unique rows of data.

    For example, a query for the variables ["stationType", "stationID"]
    with `distinct=True` will return a sorted list of "stationIDs" associated
    with each "stationType".

    See https://erddap.ioos.us/erddap/tabledap/documentation.html#distinct

    """
    if distinct:
        return f"{url}&distinct()"
    return url


def _format_search_string(server: str, query: str) -> str:
    """Generate search string for an ERDDAP server with user defined query."""
    return (
        f"{server}search/index.csv?"
        f"page=1&"
        f'itemsPerPage=1000000&searchFor="{query}"'
    )


def _multi_urlopen(url: str) -> BinaryIO | None:
    """Simpler URL openner to work with multiprocessing."""
    try:
        data = urlopen(url, requests_kwargs={"timeout": 120})
    except (
        requests.exceptions.HTTPError,
        requests.exceptions.ConnectionError,
        requests.exceptions.ReadTimeout,
    ):
        return None
    return data


def _quote_string_constraints(kwargs: dict[str, str]) -> dict[str, str]:
    """Quote constraints of String variables.

    The right-hand-side value must be surrounded by double quotes if they are
    not relative constraints.
    """
    return {
        k: f'"{v}"' if isinstance(v, str) and not _check_substrings(v) else v
        for k, v in kwargs.items()
    }


def _format_constraints_url(kwargs: dict) -> str:
    """Join the constraint variables with separator '&' and
    add to the download link.

    """
    return "".join([f"&{k}{v}" for k, v in kwargs.items()])


def _check_substrings(constraint: str | dt.datetime) -> bool:
    """Extend the OPeNDAP with extra strings."""
    # The `now` doesn't need this check, it works both quoted and unquoted.
    substrings = ["now+", "now-", "min(", "max("]
    if isinstance(constraint, dt.datetime):
        constraint = str(constraint)
    return any(True for substring in substrings if substring in constraint)


def _is_quoted(url: str) -> bool:
    """Return True if UTL is percent encoded, else False."""
    unquoted = parse.unquote_plus(url)
    return url != unquoted


def parse_dates(
    date_time: dt.datetime | str,
    *,
    dayfirst: bool = False,
    yearfirst: bool = False,
) -> float:
    """Parse dates to ERDDAP internal format.

    ERDDAP ReSTful API standardizes the representation of dates as either ISO
    strings or seconds since 1970, but internally ERDDAPY uses datetime-like
    objects. `timestamp` returns the expected strings in seconds since 1970.

    This function will shift any tz-aware, and convert naive datetimes, to UTC.
    """
    if isinstance(date_time, str):
        parse_date_time = to_datetime(
            date_time,
            dayfirst=dayfirst,
            yearfirst=yearfirst,
        ).to_pydatetime()
    else:
        parse_date_time = date_time

    # Naive datetimes tzinfo must be replaced, tz-aware should be converted.
    if not parse_date_time.tzinfo:
        parse_date_time = parse_date_time.replace(tzinfo=dt.UTC)
    else:
        parse_date_time = parse_date_time.astimezone(dt.UTC)

    return parse_date_time.timestamp()


def get_search_url(  # noqa: PLR0913, PLR0917
    server: str,
    response: str = "html",
    search_for: str | None = None,
    protocol: str | None = "tabledap",
    items_per_page: int = 1_000_000,
    page: int = 1,
    **kwargs: Any,
) -> str:
    """Build the search URL for the `server` endpoint provided.

    Args:
    ----
        search_for: "Google-like" search of the datasets' metadata.

            - Type the words you want to search for,
                with spaces between the words.
                ERDDAP will search for the words separately, not as a phrase.
            - To search for a phrase, put double quotes around the phrase
                (for example, `"wind speed"`).
            - To exclude datasets with a specific word use `-excludedWord`.
            - To exclude datasets with a specific phrase,
                use `-"excluded phrase"`
            - Searches are not case-sensitive.
            - You can search for any part of a word. For example,
                searching for `spee` will find datasets with `speed`
                and datasets with `WindSpeed`
            - The last word in a phrase may be a partial word. For example,
                to find datasets from a specific website
                (usually the start of the datasetID),
                include (for example) `"datasetID=erd"` in your search.

        server: data server endpoint.
        response: default is HTML.
        protocol: tabledap or griddap.
        items_per_page: how many items per page in the return,
            default is 1_000_000 for HTML,
            1e6 (hopefully all items) for CSV, JSON.
        page: which page to display, default is the first page (1).
        kwargs: extra search constraints based on metadata and/or
            coordinates key/value.
        metadata: `cdm_data_type`, `institution`, `ioos_category`,
            `keywords`, `long_name`, `standard_name`, and `variableName`.
            coordinates: `minLon`, `maxLon`, `minLat`, `maxLat`,
            `minTime`, and `maxTime`.

    Returns:
    -------
        url: the search URL.

    """
    server = server.rstrip("/")
    response = _clean_response(response)
    base = (
        "{server}/search/advanced.{response}"
        "?page={page}"
        "&itemsPerPage={itemsPerPage}"
        "&protocol={protocol}"
        "&cdm_data_type={cdm_data_type}"
        "&institution={institution}"
        "&ioos_category={ioos_category}"
        "&keywords={keywords}"
        "&long_name={long_name}"
        "&standard_name={standard_name}"
        "&variableName={variableName}"
        "&minLon={minLon}"
        "&maxLon={maxLon}"
        "&minLat={minLat}"
        "&maxLat={maxLat}"
        "&minTime={minTime}"
        "&maxTime={maxTime}"
    )
    if search_for:
        search_for = parse.quote_plus(search_for)
        base += "&searchFor={searchFor}"

    # Convert dates from dt.datetime to secs since 1970-01-01T00:00:00Z.
    min_time = kwargs.pop("min_time", "")
    max_time = kwargs.pop("max_time", "")
    if min_time and not _check_substrings(min_time):
        kwargs.update({"min_time": parse_dates(min_time)})
    else:
        kwargs.update({"min_time": min_time})
    if max_time and not _check_substrings(max_time):
        kwargs.update({"max_time": parse_dates(max_time)})
    else:
        kwargs.update({"max_time": max_time})

    if protocol:
        kwargs.update({"protocol": protocol})

    lower_case_search_terms = (
        "cdm_data_type",
        "institution",
        "ioos_category",
        "keywords",
        "long_name",
        "standard_name",
        "variableName",
    )
    for search_term in lower_case_search_terms:
        if search_term in kwargs:
            lowercase = kwargs[search_term].lower()
            kwargs.update({search_term: lowercase})

    # These responses should not be paginated b/c that hinders the correct
    # amount of data silently and can surprise users when the number of items
    # is greater than ERDDAP's defaults (1_000_000 items).
    # Ideally there should be no pagination for this on the ERDDAP side but for
    # now we settled for a "really big" `items_per_page` number.
    non_paginated_responses = [
        "csv",
        "csvp",
        "csv0",
        "json",
        "jsonlCSV1",
        "jsonlCSV",
        "jsonlKVP",
        "tsv",
        "tsvp",
        "tsv0",
    ]
    if response in non_paginated_responses:
        items_per_page = int(1e6)

    # ERDDAP 2.10 no longer accepts strings placeholder for dates.
    # Removing them entirely should be OK for older versions too.
    default = "(ANY)"
    return (
        base.format(
            server=server,
            response=response,
            page=page,
            itemsPerPage=items_per_page,
            protocol=kwargs.get("protocol", default),
            cdm_data_type=kwargs.get("cdm_data_type", default),
            institution=kwargs.get("institution", default),
            ioos_category=kwargs.get("ioos_category", default),
            keywords=kwargs.get("keywords", default),
            long_name=kwargs.get("long_name", default),
            standard_name=kwargs.get("standard_name", default),
            variableName=kwargs.get("variableName", default),
            minLon=kwargs.get("min_lon", default),
            maxLon=kwargs.get("max_lon", default),
            minLat=kwargs.get("min_lat", default),
            maxLat=kwargs.get("max_lat", default),
            minTime=kwargs.get("min_time", default),
            maxTime=kwargs.get("max_time", default),
            searchFor=search_for,
        )
        .replace("&minTime=(ANY)", "")
        .replace("&maxTime=(ANY)", "")
    )


def get_info_url(
    server: str,
    dataset_id: str | None,
    response: str | None,
) -> str:
    """Build the info URL for the `server` endpoint.

    Args:
    ----
        server: data server endpoint.
        dataset_id: a dataset unique id.
        If empty the full dataset listing will be returned.
        response: default is HTML.

    Returns:
    -------
        url: the info URL for the `response` chosen.

    """
    if dataset_id is None:
        return f"{server}/info/index.{response}?itemsPerPage=1000000"
    return f"{server}/info/{dataset_id}/index.{response}"


def get_categorize_url(
    server: str,
    categorize_by: str,
    value: str | None,
    response: str | None,
) -> str:
    """Build the categorize URL for the `server` endpoint.

    Args:
    ----
        server: data server endpoint.
        categorize_by: a valid attribute, e.g.: ioos_category or standard_name.
            Valid attributes are shown in
            https://erddap.ioos.us/erddap/categorize page.
        value: an attribute value.
        response: default is HTML.

    Returns:
    -------
        url: the categorized URL for the `response` chosen.

    """
    if value:
        url = f"{server}/categorize/{categorize_by}/{value}/index.{response}"
    else:
        url = f"{server}/categorize/{categorize_by}/index.{response}"
    return url


def get_download_url(  # noqa: PLR0913
    server: str,
    *,
    dataset_id: str,
    protocol: str,
    variables: list[str] | tuple[str] | None = None,
    dim_names: list[str] | tuple[str] | None = None,
    response: str = "html",
    constraints: dict[Any, Any] | None = None,
    distinct: bool = False,
) -> str:
    """Build the download URL.

    Args:
    ----
        server: data server endpoint.
        dataset_id: a dataset unique id.
        protocol: tabledap or griddap.
        variables (list/tuple): a list of the variables to download.
        dim_names (list/tuple): a list of the dimensions (griddap only).
        response (str): default is HTML.
        constraints (dict): download constraints, default None (opendap url)
        distinct (bool): if true, only unique values will be downloaded.

    Example:
    -------
            constraints = {
                'latitude<=': 41.0,
                'latitude>=': 38.0,
                'longitude<=': -69.0,
                'longitude>=': -72.0,
                'time<=': '2017-02-10T00:00:00+00:00',
                'time>=': '2016-07-10T00:00:00+00:00',
                }

        One can also use relative constraints like:
            constraints = {
                'time>': 'now-7days',
                'latitude<': 'min(longitude)+180',
                'depth>': 'max(depth)-23',
                }

    Returns:
    -------
        url (str): the download URL for the `response` chosen.

    """
    if (
        protocol == "griddap"
        and constraints is not None
        and variables is not None
        and dim_names is not None
    ):
        download_url = [
            server,
            "/",
            protocol,
            "/",
            dataset_id,
            ".",
            response,
            "?",
        ]
        for var in variables:
            sub_url = [var]
            sub_url.extend(
                f"[({constraints[dim + '>=']}):"
                f"{constraints[dim + '_step']}:"
                f"({constraints[dim + '<=']})]"
                for dim in dim_names
            )
            sub_url.append(",")
            download_url.append("".join(sub_url))
        return "".join(download_url)[:-1]

    # This is an unconstrained OPeNDAP response b/c
    # the integer based constrained version is just not worth supporting ;-p
    if response == "opendap":
        return f"{server}/{protocol}/{dataset_id}"

    url = f"{server}/{protocol}/{dataset_id}.{response}?"
    if variables:
        url += ",".join(variables)

    if constraints:
        _constraints = copy.copy(constraints)
        for k, v in _constraints.items():
            if _check_substrings(str(v)):
                continue
            # The valid operators are =, != (not equals),
            # =~ (a regular expression test), <, <=, >, and >=
            valid_time_constraints = (
                "time=",
                "time!=",
                "time=~",
                "time<",
                "time<=",
                "time>",
                "time>=",
            )
            if k.startswith(valid_time_constraints):
                _constraints.update({k: parse_dates(v)})
        _constraints = _quote_string_constraints(_constraints)
        _constraints_url = _format_constraints_url(_constraints)

        url += _constraints_url

    return _distinct(url, distinct=distinct)


data_types = [
    "asc",
    "croissant",
    "csv",
    "csv0",
    "csvp",
    "das",
    "dataTable",
    "dds",
    "dods",
    "esriCsv",
    "fgdc",
    "geoJson",
    "htmlTable",
    "iso19115",
    "iso19115_2",
    "iso19115_3_2016",
    "iso19139_2007",
    "itx",
    "json",
    "jsonlCSV",
    "jsonlCSV1",
    "jsonlKVP",
    "mat",
    "nc",
    "ncCF",
    "ncCFHeader",
    "ncCFMA",
    "ncCFMAHeader",
    "ncHeader",
    "nccsv",
    "nccsvMetadata",
    "ncoJson",
    "odvTxt",
    "parquet",
    "parquetWMeta",
    "tsv",
    "tsv0",
    "tsvp",
    "wav",
    "xhtml",
]

image_types = [
    "kml",
    "largePdf",
    "largePng",
    "pdf",
    "png",
    "smallPdf",
    "smallPng",
    "transparentPng",
]

download_formats = data_types + image_types
