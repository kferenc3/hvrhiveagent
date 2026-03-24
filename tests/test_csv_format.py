"""
Tests for hvrhiveagent.get_csv_format — CSV SerDe property generation
from HVR FileFormat action responses.
"""
import hvrhiveagent
from conftest import make_options


def test_no_api_response_returns_defaults(monkeypatch):
    opts = make_options()
    opts.connections.hvr6.get.return_value = None
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    serde_props, tbl_props = hvrhiveagent.get_csv_format()
    assert "skip.header.line.count" in tbl_props
    assert "'1'" in tbl_props
    assert "field.delim" in serde_props
    assert "line.delim" in serde_props


def test_all_params_set(monkeypatch):
    opts = make_options()
    opts.connections.hvr6.get.return_value = [
        {
            'params': {
                'HeaderLine': '2',
                'FieldSeparator': '|',
                'LineSeparator': '\n',
                'EscapeCharacter': '/',
                'NullRepresentation': 'NULL',
            }
        }
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    serde_props, tbl_props = hvrhiveagent.get_csv_format()
    assert "'2'" in tbl_props
    assert "field.delim" in serde_props


def test_only_headerline_param_uses_defaults_for_rest(monkeypatch):
    opts = make_options()
    opts.connections.hvr6.get.return_value = [
        {'params': {'HeaderLine': '0'}}
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    serde_props, tbl_props = hvrhiveagent.get_csv_format()
    assert "'0'" in tbl_props
    assert "field.delim" in serde_props


def test_escape_char_in_escaping_dict_is_translated(monkeypatch):
    # Backslash is in escaping_dict and should be translated
    opts = make_options()
    opts.connections.hvr6.get.return_value = [
        {
            'params': {
                'HeaderLine': '1',
                'FieldSeparator': ',',
                'LineSeparator': '\n',
                'EscapeCharacter': '\\',
                'NullRepresentation': 'NULL',
            }
        }
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    serde_props, tbl_props = hvrhiveagent.get_csv_format()
    assert "escape.delim" in serde_props


def test_null_representation_in_escaping_dict_is_translated(monkeypatch):
    # '\N' is in escaping_dict and should be translated
    opts = make_options()
    opts.connections.hvr6.get.return_value = [
        {
            'params': {
                'HeaderLine': '1',
                'FieldSeparator': ',',
                'LineSeparator': '\n',
                'EscapeCharacter': '/',
                'NullRepresentation': '\\N',
            }
        }
    ]
    monkeypatch.setattr(hvrhiveagent, 'options', opts, raising=False)

    serde_props, tbl_props = hvrhiveagent.get_csv_format()
    assert "serialization.null.format" in serde_props
