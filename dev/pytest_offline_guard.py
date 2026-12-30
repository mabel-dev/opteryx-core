# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# See the License at http://www.apache.org/licenses/LICENSE-2.0
# Distributed on an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND.

"""pytest plugin loaded only by `make ci` (`-p pytest_offline_guard`).

`make ci` runs CI's regression set on a dev machine, where reaching live services
(GCS, the shared PostgreSQL catalog box) is not allowed. Tests that need them carry
`pytest.mark.live` and are deselected; this refuses any Python socket connection
off this machine, so an UNMARKED live test fails here, naming the address, instead
of reaching the service. Native (C++) connections bypass Python sockets: `make ci`
also points the proxy variables curl honours at a closed port.
"""

import ipaddress
import socket

_connect = socket.socket.connect
_connect_ex = socket.socket.connect_ex


def _on_this_machine(address) -> bool:
    if not isinstance(address, tuple):
        return True  # AF_UNIX path
    host = address[0]
    if host == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False  # a hostname other than localhost


def _refuse(address):
    raise ConnectionRefusedError(
        f"make ci is offline: connection to {address!r} refused. "
        "A test that needs a live service is marked `pytest.mark.live`."
    )


def _guarded_connect(self, address):
    if not _on_this_machine(address):
        _refuse(address)
    return _connect(self, address)


def _guarded_connect_ex(self, address):
    if not _on_this_machine(address):
        _refuse(address)
    return _connect_ex(self, address)


def pytest_configure(config):
    socket.socket.connect = _guarded_connect
    socket.socket.connect_ex = _guarded_connect_ex


# self-check: loopback allowed, anything else refused
assert _on_this_machine(("127.0.0.1", 1)) and _on_this_machine(("::1", 1, 0, 0))
assert not _on_this_machine(("8.8.8.8", 443)) and not _on_this_machine(("storage.googleapis.com", 443))
