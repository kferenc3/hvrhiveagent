"""
Tests for HvrClient.login_token and HvrClient.get — authentication flow and
REST request handling.

All network calls (requests.post, requests.get) are mocked.
pwd_en_de_crypt is stubbed via conftest.make_hvr_client so the
connection-string crypto does not require key files.
"""
import time
import pytest
from unittest.mock import MagicMock, patch
import hvrhiveagent
from conftest import make_hvr_client


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _make_client(monkeypatch, *, secret_type='pwd', secret='mysecret'):
    """Create an HvrClient with crypto stubbed out."""
    connect_string = f"http://hvrhub:4341 hubuser {secret_type} {secret}"
    client = make_hvr_client(monkeypatch, connect_string)

    # Manually initialise the fields __init__ would set after parse_connect_string
    parsed = client.parse_connect_string()
    client.username = parsed['username']
    client.uri = parsed['uri']
    client.password = parsed.get('password', '')
    client.refresh_token = parsed.get('refresh_token', '')
    client.refresh_token_valid_until = parsed.get('refresh_token_valid_until', 0)
    client.bearer_token = None
    client.bearer_token_valid_until = 0
    client.verify_ssl = True
    return client


def _ok_response(access_token='bearer_abc', expires_in=3600, refresh_token='new_refresh'):
    rq = MagicMock()
    rq.ok = True
    rq.status_code = 200
    rq.json.return_value = {
        'access_token': access_token,
        'expires_in': expires_in,
        'refresh_token': refresh_token,
    }
    return rq


def _error_response(status_code=500, text='Internal Server Error'):
    rq = MagicMock()
    rq.ok = False
    rq.status_code = status_code
    rq.text = text
    return rq


# ---------------------------------------------------------------------------
# login_token — cached token still valid
# ---------------------------------------------------------------------------

class TestLoginTokenCached:
    def test_returns_cached_token_without_http_call(self, monkeypatch):
        client = _make_client(monkeypatch)
        client.bearer_token = 'cached_token'
        client.bearer_token_valid_until = time.time() + 9999

        with patch('hvrhiveagent.requests.post') as mock_post:
            result = client.login_token()

        assert result == 'cached_token'
        mock_post.assert_not_called()


# ---------------------------------------------------------------------------
# login_token — password authentication
# ---------------------------------------------------------------------------

class TestLoginTokenPassword:
    def test_posts_to_password_endpoint(self, monkeypatch):
        client = _make_client(monkeypatch, secret_type='pwd', secret='mypassword')
        client.bearer_token_valid_until = 0  # expired

        with patch('hvrhiveagent.requests.post', return_value=_ok_response()) as mock_post:
            client.login_token()

        assert mock_post.called
        url = mock_post.call_args.args[0]
        assert '/auth/v1/password' in url

    def test_stores_bearer_token_on_success(self, monkeypatch):
        client = _make_client(monkeypatch, secret_type='pwd')
        client.bearer_token_valid_until = 0

        with patch('hvrhiveagent.requests.post', return_value=_ok_response(access_token='tok123')):
            result = client.login_token()

        assert result == 'tok123'
        assert client.bearer_token == 'tok123'

    def test_bearer_valid_until_set_to_future(self, monkeypatch):
        client = _make_client(monkeypatch, secret_type='pwd')
        client.bearer_token_valid_until = 0
        before = time.time()

        with patch('hvrhiveagent.requests.post', return_value=_ok_response(expires_in=3600)):
            client.login_token()

        assert client.bearer_token_valid_until > before

    def test_refresh_token_stored_after_password_auth(self, monkeypatch):
        client = _make_client(monkeypatch, secret_type='pwd')
        client.bearer_token_valid_until = 0

        with patch('hvrhiveagent.requests.post', return_value=_ok_response(refresh_token='rt_new')):
            client.login_token()

        # pwd_en_de_crypt is faked to return "enc(...)" on encrypt
        assert client.refresh_token == 'enc(rt_new)'

    def test_http_403_raises_connection_error(self, monkeypatch):
        client = _make_client(monkeypatch, secret_type='pwd')
        client.bearer_token_valid_until = 0

        with patch('hvrhiveagent.requests.post', return_value=_error_response(status_code=403)):
            with pytest.raises(ConnectionError):
                client.login_token()

    def test_http_500_raises_connection_error(self, monkeypatch):
        client = _make_client(monkeypatch, secret_type='pwd')
        client.bearer_token_valid_until = 0

        with patch('hvrhiveagent.requests.post', return_value=_error_response(status_code=500)):
            with pytest.raises(ConnectionError):
                client.login_token()


# ---------------------------------------------------------------------------
# login_token — refresh token authentication
# ---------------------------------------------------------------------------

class TestLoginTokenRefresh:
    def _make_refr_client(self, monkeypatch):
        client = _make_client(monkeypatch, secret_type='refr', secret='myrefreshtoken')
        # Force bearer expired but refresh token still valid
        client.bearer_token_valid_until = 0
        client.refresh_token_valid_until = time.time() + 9999
        return client

    def test_posts_to_refresh_endpoint(self, monkeypatch):
        client = self._make_refr_client(monkeypatch)

        with patch('hvrhiveagent.requests.post', return_value=_ok_response()) as mock_post:
            client.login_token()

        url = mock_post.call_args.args[0]
        assert '/auth/v1/refresh' in url

    def test_password_endpoint_not_called_when_refresh_valid(self, monkeypatch):
        client = self._make_refr_client(monkeypatch)

        with patch('hvrhiveagent.requests.post', return_value=_ok_response()) as mock_post:
            client.login_token()

        url = mock_post.call_args.args[0]
        assert '/auth/v1/password' not in url

    def test_expired_refresh_token_falls_back_to_password(self, monkeypatch):
        client = _make_client(monkeypatch, secret_type='refr', secret='myrefreshtoken')
        client.bearer_token_valid_until = 0
        client.refresh_token_valid_until = 0  # also expired

        with patch('hvrhiveagent.requests.post', return_value=_ok_response()) as mock_post:
            client.login_token()

        url = mock_post.call_args.args[0]
        assert '/auth/v1/password' in url


# ---------------------------------------------------------------------------
# HvrClient.get
# ---------------------------------------------------------------------------

class TestHvrClientGet:
    def _make_get_client(self, monkeypatch):
        client = _make_client(monkeypatch)
        # Stub login_token so get() doesn't need a live auth server
        monkeypatch.setattr(client, 'login_token', lambda: 'test_token')
        return client

    def test_get_returns_parsed_json(self, monkeypatch):
        client = self._make_get_client(monkeypatch)
        rq = MagicMock()
        rq.ok = True
        rq.status_code = 200
        rq.text = '{"key": "value"}'
        rq.json.return_value = {'key': 'value'}

        with patch('hvrhiveagent.requests.get', return_value=rq):
            result = client.get('/some/path', {}, {}, None, True)

        assert result == {'key': 'value'}

    def test_get_returns_text_when_not_json(self, monkeypatch):
        client = self._make_get_client(monkeypatch)
        rq = MagicMock()
        rq.ok = True
        rq.status_code = 200
        rq.text = 'plain text response'

        with patch('hvrhiveagent.requests.get', return_value=rq):
            result = client.get('/some/path', {}, {}, None, False)

        assert result == 'plain text response'

    def test_get_returns_none_when_empty_body(self, monkeypatch):
        client = self._make_get_client(monkeypatch)
        rq = MagicMock()
        rq.ok = True
        rq.status_code = 200
        rq.text = ''

        with patch('hvrhiveagent.requests.get', return_value=rq):
            result = client.get('/some/path', {}, {}, None, True)

        assert result is None

    def test_get_raises_on_http_error(self, monkeypatch):
        client = self._make_get_client(monkeypatch)
        rq = MagicMock()
        rq.ok = False
        rq.status_code = 404
        rq.text = 'Not Found'

        with patch('hvrhiveagent.requests.get', return_value=rq):
            with pytest.raises(ConnectionError, match='404'):
                client.get('/missing/path', {}, {}, None, True)

    def test_get_includes_auth_header(self, monkeypatch):
        client = self._make_get_client(monkeypatch)
        rq = MagicMock()
        rq.ok = True
        rq.status_code = 200
        rq.text = ''

        with patch('hvrhiveagent.requests.get', return_value=rq) as mock_get:
            client.get('/some/path', {}, {}, None, True)

        headers = mock_get.call_args.kwargs.get('headers') or mock_get.call_args[1].get('headers', {})
        assert 'Authorization' in headers
        assert 'test_token' in headers['Authorization']
