"""
Tests for hvr_pwd_encrypt module.

Covers:
  - pwd_en_de_crypt encrypt mode (with and without password)
  - pwd_en_de_crypt decrypt mode (sys.exit guard)
  - main() --help flag
  - main() -d flag
  - main() normal encrypt flow
"""
import base64
import sys
import pytest
from unittest.mock import patch, mock_open

from cryptography.hazmat.primitives.asymmetric import rsa, padding as _padding
from cryptography.hazmat.primitives import serialization

import hvr_pwd_encrypt
from hvr_pwd_encrypt import pwd_en_de_crypt, main


# ---------------------------------------------------------------------------
# Module-level test key pair (generated once, reused across tests)
# ---------------------------------------------------------------------------

def _generate_test_keypair():
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pub_pem = private_key.public_key().public_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    return private_key, pub_pem


_PRIVATE_KEY, _PUBLIC_PEM = _generate_test_keypair()


def _decrypt(b64_ciphertext: str) -> bytes:
    return _PRIVATE_KEY.decrypt(base64.b64decode(b64_ciphertext), _padding.PKCS1v15())


# ---------------------------------------------------------------------------
# pwd_en_de_crypt — encrypt mode
# ---------------------------------------------------------------------------

class TestPwdEnDeCryptEncrypt:
    def test_returns_base64_encoded_string(self):
        with patch('builtins.open', mock_open(read_data=_PUBLIC_PEM)), \
             patch('getpass.getpass', return_value=''):
            result = pwd_en_de_crypt('hello', 'encrypt', '/fake/pub.pem')
        assert isinstance(result, str)
        # Must be valid base64
        assert base64.b64decode(result)

    def test_encrypts_message_without_password(self):
        with patch('builtins.open', mock_open(read_data=_PUBLIC_PEM)), \
             patch('getpass.getpass', return_value=''):
            result = pwd_en_de_crypt('testmessage', 'encrypt', '/fake/pub.pem')
        assert _decrypt(result) == b'testmessage'

    def test_appends_password_with_space_when_provided(self):
        with patch('builtins.open', mock_open(read_data=_PUBLIC_PEM)), \
             patch('getpass.getpass', return_value='secret'):
            result = pwd_en_de_crypt('user', 'encrypt', '/fake/pub.pem')
        assert _decrypt(result) == b'user secret'

    def test_reads_key_from_provided_path(self):
        with patch('builtins.open', mock_open(read_data=_PUBLIC_PEM)) as m, \
             patch('getpass.getpass', return_value=''):
            pwd_en_de_crypt('msg', 'encrypt', '/custom/path.pem')
        m.assert_called_once_with('/custom/path.pem', mode='rb')

    def test_empty_password_does_not_append_anything(self):
        with patch('builtins.open', mock_open(read_data=_PUBLIC_PEM)), \
             patch('getpass.getpass', return_value=''):
            result = pwd_en_de_crypt('onlymessage', 'encrypt', '/fake/pub.pem')
        assert _decrypt(result) == b'onlymessage'

    def test_two_different_messages_decrypt_to_different_plaintexts(self):
        with patch('builtins.open', mock_open(read_data=_PUBLIC_PEM)), \
             patch('getpass.getpass', return_value=''):
            r1 = pwd_en_de_crypt('aaaa', 'encrypt', '/fake/pub.pem')
            r2 = pwd_en_de_crypt('bbbb', 'encrypt', '/fake/pub.pem')
        assert _decrypt(r1) != _decrypt(r2)


# ---------------------------------------------------------------------------
# pwd_en_de_crypt — decrypt mode
# ---------------------------------------------------------------------------

class TestPwdEnDeCryptDecrypt:
    def test_decrypt_mode_exits_with_code_0(self):
        with pytest.raises(SystemExit) as exc_info:
            pwd_en_de_crypt('anything', 'decrypt', '/fake/pub.pem')
        assert exc_info.value.code == 0


# ---------------------------------------------------------------------------
# main() — --help flag
# ---------------------------------------------------------------------------

class TestMainHelp:
    def test_returns_0(self, monkeypatch):
        monkeypatch.setattr(sys, 'argv', ['hvr_pwd_encrypt.py', '--help'])
        assert main() == 0

    def test_prints_docstring(self, monkeypatch, capsys):
        monkeypatch.setattr(sys, 'argv', ['hvr_pwd_encrypt.py', '--help'])
        main()
        out = capsys.readouterr().out
        assert 'encrypt' in out.lower()
        assert 'public_key_path' in out or 'public key' in out.lower()


# ---------------------------------------------------------------------------
# main() — -d flag
# ---------------------------------------------------------------------------

class TestMainDecryptFlag:
    def test_prints_not_allowed_message(self, monkeypatch, capsys):
        monkeypatch.setattr(sys, 'argv', ['hvr_pwd_encrypt.py', '-d'])
        # pub_loc_ok is not set in the -d branch; NameError is expected after printing
        with pytest.raises((NameError, UnboundLocalError)):
            main()
        out = capsys.readouterr().out
        assert 'not allowed' in out.lower()


# ---------------------------------------------------------------------------
# main() — normal encrypt flow
# ---------------------------------------------------------------------------

class TestMainEncrypt:
    def test_delegates_to_pwd_en_de_crypt(self, monkeypatch):
        monkeypatch.setattr(sys, 'argv', ['hvr_pwd_encrypt.py', 'mymessage', '/fake/pub.pem'])
        monkeypatch.setattr(hvr_pwd_encrypt.os, 'access', lambda path, mode: True)
        with patch('hvr_pwd_encrypt.pwd_en_de_crypt', return_value='enc_result') as mock_enc:
            result = main()
        mock_enc.assert_called_once_with('mymessage', 'encrypt', '/fake/pub.pem')
        assert result == 'enc_result'

    def test_uses_argv1_as_message_and_argv2_as_key_path(self, monkeypatch):
        monkeypatch.setattr(sys, 'argv', ['hvr_pwd_encrypt.py', 'the_message', '/the/key.pem'])
        monkeypatch.setattr(hvr_pwd_encrypt.os, 'access', lambda path, mode: True)
        with patch('hvr_pwd_encrypt.pwd_en_de_crypt', return_value='x') as mock_enc:
            main()
        args = mock_enc.call_args.args
        assert args[0] == 'the_message'
        assert args[2] == '/the/key.pem'

    def test_inaccessible_key_file_does_not_raise_due_to_dead_code_guard(self, monkeypatch):
        """pub_loc_ok=False: the guard `if not ok: if ok: raise` is dead code,
        so no FileNotFoundError is raised and encryption is still attempted."""
        monkeypatch.setattr(sys, 'argv', ['hvr_pwd_encrypt.py', 'msg', '/nonexistent.pem'])
        monkeypatch.setattr(hvr_pwd_encrypt.os, 'access', lambda path, mode: False)
        with patch('hvr_pwd_encrypt.pwd_en_de_crypt', return_value='y'):
            result = main()
        assert result == 'y'

    def test_full_integration_encrypts_real_message(self, monkeypatch, tmp_path):
        key_path = tmp_path / 'test_pub.pem'
        key_path.write_bytes(_PUBLIC_PEM)
        monkeypatch.setattr(sys, 'argv', ['hvr_pwd_encrypt.py', 'realtest', str(key_path)])
        with patch('getpass.getpass', return_value=''):
            result = main()
        assert _decrypt(result) == b'realtest'
