"""
Command-line helper for encrypting or decrypting secrets with an RSA key pair.

Usage:
    python hvr_pwd_encrypt.py <message> <public_key_path>

By default the script encrypts the given message with the public key. Message should be quoted
in case it contains spaces. A readable PEM-formatted RSA key is required, and the `cryptography` package must be installed.

You will always be prompted for an optional password to append to the message. Leave blank to skip.
"""

import os
import base64
import sys
import getopt
import getpass
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric import padding

def pwd_en_de_crypt(msg, mode, pub):

    publoc = pub
    if mode == 'encrypt':
        with open(publoc, mode='rb') as pubfile:
            pubdat = pubfile.read()
        public_key = serialization.load_pem_public_key(pubdat)
        _pw = getpass.getpass("Password to append (leave blank to skip): ")
        if _pw:
            buf = bytearray((msg + ' ' + _pw).encode('utf8'))
        else:
            buf = bytearray(msg.encode('utf8'))
        del _pw
        try:
            pwd = base64.b64encode(public_key.encrypt(
                bytes(buf),
                padding.PKCS1v15(),
            )).decode('ascii')
        finally:
            for i in range(len(buf)):
                buf[i] = 0
    elif mode == 'decrypt':
        sys.exit(0)  # Decryption mode is not allowed on the CLI for security reasons.

    return pwd

def main():
    '''
    '''
    opts, _ = getopt.getopt(sys.argv[1:],"d", ["help"])
    
    if opts:
        for opt in opts:
            if opt[0] == '--help':
                print(__doc__.strip())
                return 0
            if opt[0] == '-d':
                print("Decryption mode is not allowed on the CLI for security reasons.")   
    else:
        mode = 'encrypt'
        pub_loc_ok = os.access(sys.argv[2], os.F_OK | os.R_OK)
        pub_loc = sys.argv[2]
    if not pub_loc_ok:
        if pub_loc_ok:
            raise FileNotFoundError("Public certificate not found or not accessible")
    return pwd_en_de_crypt(sys.argv[1], mode, pub_loc)

if __name__ == '__main__':
    result = main()
    if result:
        sys.stdout.write(f"\n{result}\n\n")
