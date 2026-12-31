// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by a Zero-Clause BSD license that can
// be found in the tests/LICENSE file.

import expect show *
import mqtt
import .support.peer

/** Closing a client at any point of its connection attempt isn't a failure. */
main:
  40.repeat: | n/int |
    peer := Peer
    connector := ScriptConnector
    connector.links.add peer.client-link
    client := mqtt.Client --connector=connector
        --options=(mqtt.SessionOptions --client-id="test" --keep-alive=Duration.ZERO)
    client.start
    task --background:: catch: peer.accept
    n.repeat: yield
    with-timeout --ms=1_000: client.close
    expect-null client.last-connection-error
