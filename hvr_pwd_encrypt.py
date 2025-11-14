"""
Command-line helper for encrypting or decrypting secrets with an RSA key pair.

Usage:
    python hvr_pwd_encrypt.py [-d] <message> <private_key_path> <public_key_path>

By default the script encrypts the given message with the public key. Message should be quoted
in case it contains spaces. Adding the `-d` flag switches to decryption, 
expecting the message to be base64 text that was produced by this script. Both commands require 
readable PEM-formatted RSA keys, and the `cryptography` package must be installed.
"""

import os
import base64
import sys
import getopt
from cryptography.hazmat.primitives import serialization, hashes
from cryptography.hazmat.primitives.asymmetric import padding

def pwd_en_de_crypt(msg, mode, priv, pub):

    privloc = priv
    publoc = pub
    if mode == 'encrypt':
            with open(publoc, mode='rb') as pubfile:
                pubdat = pubfile.read()
            public_key = serialization.load_pem_public_key(pubdat)
            pwd = base64.b64encode(public_key.encrypt(
                msg.encode('utf8'),
                padding.PKCS1v15(),
            )).decode('ascii')
    elif mode == 'decrypt':
        with open(privloc, mode='rb') as privfile:
            privdat = privfile.read()
            private_key = serialization.load_pem_private_key(
                privdat,
                password=None,
            )
            pwd = private_key.decrypt(
                base64.b64decode(msg),
                padding.PKCS1v15(),
            ).decode('utf-8')
    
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
                mode = 'decrypt'
                if len(sys.argv) != 5:
                    raise Exception('''Invalid arguments. Usage: python hvr_pwd_encrypt.py [-d] message priv_loc pub_loc''')
                priv_loc_ok = os.access(sys.argv[3], os.F_OK | os.R_OK)
                priv_loc = sys.argv[3]
                pub_loc_ok = os.access(sys.argv[4], os.F_OK | os.R_OK)
                pub_loc = sys.argv[4]
    else:
        mode = 'encrypt'
        priv_loc_ok = os.access(sys.argv[2], os.F_OK | os.R_OK)
        priv_loc = sys.argv[2]
        pub_loc_ok = os.access(sys.argv[3], os.F_OK | os.R_OK)
        pub_loc = sys.argv[3]
    if not priv_loc_ok or not pub_loc_ok:
        if priv_loc_ok:
            raise FileNotFoundError("Public certificate not found or not accessible")
        elif not priv_loc_ok and not pub_loc_ok:
            raise FileNotFoundError("Certificates not found or not accessible")
        else:
            raise FileNotFoundError("Private certificate not found or not accessible")
    return pwd_en_de_crypt(sys.argv[1], mode, priv_loc, pub_loc)

if __name__ == '__main__':
    result = main()
    if result:
        sys.stdout.write(f"\n{result}\n\n")
