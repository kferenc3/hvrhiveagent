"""
Wrapper around pyhive's hive.Connection that fixes silent ssl_cert ignore.

pyhive unconditionally creates a plain TSocket regardless of ssl_cert when
using binary (non-HTTP) transport.  This module replicates the correct socket
and SASL transport setup and passes the result via thrift_transport so the
fix lives outside the installed package.
"""

import ssl
from thrift.transport import TSocket
from thrift.transport import TSSLSocket
import thrift_sasl
from pyhive import hive
from pyhive.hive import get_installed_sasl


def hive_connect(
    host,
    port=10000,
    username=None,
    database="default",
    password=None,
    auth="LDAP",
    ssl_cert=None,
    check_hostname=False,
    configuration=None,
):
    """
    Drop-in replacement for hive.Connection that honours ssl_cert for binary
    (non-HTTP) SASL transport.

    Supported auth values: 'LDAP', 'NONE', 'NOSASL'.
    All other keyword arguments are forwarded to hive.Connection unchanged.
    """
    if ssl_cert:
        _ctx = ssl.create_default_context(cafile=ssl_cert)
        _ctx.check_hostname = bool(check_hostname) if check_hostname is not None else False
        socket = TSSLSocket.TSSLSocket(host, port, ssl_context=_ctx)
    else:
        socket = TSocket.TSocket(host, port)

    if auth == "NOSASL":
        import thrift.transport.TTransport
        transport = thrift.transport.TTransport.TBufferedTransport(socket)
    elif auth in ("LDAP", "NONE", "CUSTOM"):
        sasl_auth = "PLAIN"
        if password is None:
            password = "x"
        transport = thrift_sasl.TSaslClientTransport(
            lambda: get_installed_sasl(
                host=host,
                sasl_auth=sasl_auth,
                service=None,
                username=username,
                password=password,
            ),
            sasl_auth,
            socket,
        )
    else:
        raise NotImplementedError(
            "hive_connect wrapper supports LDAP, NONE, NOSASL, CUSTOM; "
            "got {!r}".format(auth)
        )

    # thrift_transport is incompatible with host/port/auth/password in pyhive,
    # so we pass only the session-level parameters alongside it.
    return hive.Connection(
        thrift_transport=transport,
        username=username,
        database=database,
        configuration=configuration,
    )
