"""Tests for src/api/get_data.py against the real API (API_URL in .env).

The API is hosted on Render and can take ~40s+ to wake from a cold start,
so real calls use get_data's default 120s timeout. Requires network access.
"""

import os
from urllib.parse import urlsplit

import pytest
from dotenv import load_dotenv

from src.api.get_data import get_data

load_dotenv()
API_URL = os.getenv("API_URL")

pytestmark = pytest.mark.skipif(not API_URL, reason="API_URL not set in .env")

USER_FIELDS = {"user_id", "name", "email", "gender", "birth_date", "created_at", "membership"}


@pytest.fixture(scope="module", autouse=True)
def warm_up_api():
    """Wake the API once (default 120s timeout) so later tests don't hit a cold start."""
    get_data(API_URL)


# ---------- success ----------

def test_returns_one_user_by_default():
    data = get_data(API_URL)

    assert isinstance(data, list)
    assert len(data) == 1
    assert set(data[0]) == USER_FIELDS


@pytest.mark.parametrize("num", [1, 2, 5])
def test_num_param_returns_n_users(num):
    data = get_data(API_URL, params={"num": num})

    assert isinstance(data, list)
    assert len(data) == num
    for user in data:
        assert set(user) == USER_FIELDS


def test_user_field_values():
    user = get_data(API_URL)[0]

    assert user["membership"] in {"free", "premium"}
    assert user["gender"] in {"M", "F"}
    assert "@" in user["email"]


# ---------- errors ----------

@pytest.mark.parametrize("num", [0, "abc"])
def test_invalid_num_returns_none(capsys, num):
    # FastAPI validation rejects these with 422
    assert get_data(API_URL, params={"num": num}) is None
    assert "HTTP error: 422" in capsys.readouterr().out


def test_unknown_path_returns_none(capsys):
    parts = urlsplit(API_URL)
    bad_url = f"{parts.scheme}://{parts.netloc}/does_not_exist"

    assert get_data(bad_url) is None
    assert "HTTP error: 404" in capsys.readouterr().out


def test_timeout_returns_none(capsys):
    # A tiny timeout forces requests.Timeout without waiting the full 120s.
    assert get_data(API_URL, timeout=0.001) is None
    assert "Api request timeout." in capsys.readouterr().out
