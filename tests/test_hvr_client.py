"""
Tests for HvrClient.parse_connect_string — HVR hub connection string parsing.
"""
import pytest
import hvrhiveagent
from conftest import make_hvr_client


def test_pwd_secret_type_sets_password(monkeypatch):
    client = make_hvr_client(monkeypatch, "http://hvrhub:4341 hubuser pwd mypassword")
    result = client.parse_connect_string()
    assert result['uri'] == 'http://hvrhub:4341'
    assert result['username'] == 'hubuser'
    assert result['password'] == 'enc(mypassword)'
    assert 'refresh_token' not in result


def test_refr_secret_type_sets_refresh_token(monkeypatch):
    client = make_hvr_client(monkeypatch, "http://hvrhub:4341 hubuser refr mytoken")
    result = client.parse_connect_string()
    assert result['uri'] == 'http://hvrhub:4341'
    assert result['username'] == 'hubuser'
    assert result['refresh_token'] == 'enc(mytoken)'
    assert 'refresh_token_valid_until' in result


def test_empty_decrypt_result_raises(monkeypatch):
    client = make_hvr_client(monkeypatch, "")
    with pytest.raises(ValueError, match="Invalid connection string"):
        client.parse_connect_string()


def test_wrong_arg_count_raises(monkeypatch):
    client = make_hvr_client(monkeypatch, "http://hvrhub:4341 hubuser pwd")
    with pytest.raises(ValueError, match="Expecting HVR connection"):
        client.parse_connect_string()


def test_unknown_secret_type_raises(monkeypatch):
    client = make_hvr_client(monkeypatch, "http://hvrhub:4341 hubuser token mytoken")
    with pytest.raises(ValueError, match="Secret type must be 'pwd' or 'refr'"):
        client.parse_connect_string()


def test_single_quoted_args_are_unquoted(monkeypatch):
    client = make_hvr_client(monkeypatch, "'http://hvrhub:4341' 'hubuser' pwd 'mypassword'")
    result = client.parse_connect_string()
    assert result['uri'] == 'http://hvrhub:4341'
    assert result['username'] == 'hubuser'
    assert result['password'] == 'enc(mypassword)'
