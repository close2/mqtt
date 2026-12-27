// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import statemachine show *

import .broker
import .broker-state_
import .completion_
import .errors
import .link
import .packets
import .payload-store

/**
The lifetime of a broker.

```
Idle_ --> Accepting_ --> Stopping_ --> Stopped_
```

An event of a $ServedClient_ may call this machine, but not the other way round. Otherwise two
  tasks could wait for each other.
*/
class BrokerMachine_ extends Machine:
  max-clients_/int
  /** A $ServedClient_ for each connection. */
  clients_/List := []
  client-errors/int := 0
  last-client-error/any := null
  /** Why the broker stopped. */
  failure/any := null
  lifetime/Completion_ := Completion_
  /** The task that accepts clients. */
  acceptor/Task? := null

  constructor .max-clients_: start Idle_

  state_ -> BrokerPhase_: return current as BrokerPhase_

  begin broker/Broker -> none: event: state_.begin broker
  is-stopping -> bool: return event: state_.is-stopping
  is-idle -> bool: return event: current is Idle_

  /** Stops the $broker, unless that has already happened. The $reason is null if nothing failed. */
  close broker/Broker --reason/any=null -> none:
    event:
      if reason and not failure: failure = reason
      if not state_.is-stopping: state_.become (Stopping_ broker)

  /** Returns false if the broker doesn't accept the $client. */
  add client/ServedClient_ -> bool:
    return event:
      if state_.is-stopping or clients_.size >= max-clients_: false
      else:
        clients_.add client
        true

  remove client/ServedClient_ -> none: event: clients_.remove client

  /** Counts the $failure of a client. Returns false if the broker is the reason for it. */
  report failure/any -> bool:
    return event:
      if state_.is-stopping: false
      else:
        client-errors++
        last-client-error = failure
        true

  /** Whether the current task belongs to the broker. */
  is-own-task -> bool:
    self := Task.current
    return event: identical self acceptor or (clients_.any: identical it.worker self)

abstract class BrokerPhase_ extends State:
  is-stopping -> bool: return false
  begin broker/Broker -> none: throw "ALREADY_STARTED"

class Idle_ extends BrokerPhase_:
  begin broker/Broker: become (Accepting_ broker)

class Accepting_ extends BrokerPhase_:
  broker/Broker
  constructor .broker:

  enter:
    failure := retry-out-of-memory_:
      run --background:: guard-task_ (:: accept_): broker.machine_.close broker --reason=it
      broker.run-background_ this
    if failure: broker.machine_.close broker --reason=failure

  accept_ -> none:
    broker.machine_.acceptor = Task.current
    failure := catch: broker.accept-clients_
    retry-out-of-memory_: broker.machine_.close broker --reason=failure

class Stopping_ extends BrokerPhase_:
  broker/Broker
  constructor .broker:
  is-stopping: return true

  enter:
    retry-out-of-memory_: broker.listener_.close
    failure := retry-out-of-memory_: run --background:: guard-task_ (:: finish_): become (Stopped_ it)
    if failure: become (Stopped_ failure)

  finish_ -> none:
    root := broker.machine_
    clients := []
    retry-out-of-memory_: clients = event: root.clients_.copy
    clients.do: | client/ServedClient_ | retry-out-of-memory_: client.disconnect
    retry-out-of-memory_: await: root.clients_.is-empty
    cleanup-failure := retry-out-of-memory_: broker.state_.close
    failure := root.failure or cleanup-failure
    if failure: retry-out-of-memory_: broker.logger_.error "broker failed" --tags={"error": failure}
    retry-out-of-memory_: become (Stopped_ failure)

class Stopped_ extends BrokerPhase_:
  failure/any
  constructor .failure:
  is-stopping: return true
  enter: retry-out-of-memory_: (machine as BrokerMachine_).lifetime.complete --failure=failure

/**
The connection of a client of the broker.

```
Handshaking_ --> Serving_ --> Gone_
```
*/
class ServedClient_ extends Machine:
  broker/Broker
  id/string? := null
  /** The task that calls the code of the application. */
  worker/Task? := null
  constructor .broker:

  disconnect -> none:
    event:
      state := current
      if not state: start (Gone_ this null)
      else if state is not Gone_: state.become (Gone_ this null)

  /** The identifier of the client for logs. A client must not be able to forge lines of the log. */
  printable-id -> string?:
    return id and (id.to-byte-array.any: it < ' ' or it == 0x7f) ? "(not printable)" : id

class Handshaking_ extends State:
  client/ServedClient_
  connection/PacketConnection_
  constructor .client .connection: own connection

  enter:
    failure := retry-out-of-memory_: run --background:: guard-task_ (:: handshake_): become (Gone_ client it)
    if failure: become (Gone_ client failure)

  handshake_ -> none:
    broker := client.broker
    client.worker = Task.current
    request/ConnectPacket? := null
    session/AttachedSession_? := null
    defer: if session: session.close
    failure := catch:
      with-timeout broker.limits_.handshake-timeout:
        packet := connection.read --expected-kind=ConnectPacket.TYPE
        if not packet: throw (ConnectionError "CONNECTION_CLOSED" null)
        request = packet as ConnectPacket
        client.id = request.client-id
        connection.wire = broker.wire-for_ request
        broker.authorize_ request connection
      session = AttachedSession_ broker
      session.attachment = broker.state_.attach request connection Time.monotonic-us
          --owner=(broker.owner_ request connection)
      // The session has a copy.
      request.last-will = null
      // The broker might have chosen it.
      client.id = session.attachment.session.id
      next := Serving_ client connection request session
      session = null  // Now owned by the next state.
      release connection
      become next
    if not failure or not is-active: return
    refusal := broker.refusal_ request failure
    // The client might be gone. The first failure is the interesting one.
    if refusal: catch: connection.write refusal
    if failure is NotAuthorizedError_:
      retry-out-of-memory_: broker.logger_.info "client not authorized" --tags={"client": client.printable-id}
      failure = null
    retry-out-of-memory_: become (Gone_ client failure)

/** Detaches the connection from its session when it is closed. */
class AttachedSession_:
  broker/Broker
  attachment/Attachment_? := null
  /** Whether the client disconnected on its own, and doesn't want its will to be published. */
  is-graceful/bool := false
  constructor .broker:

  session -> BrokerSession_: return attachment.session
  generation -> int: return attachment.generation

  close -> none:
    if not attachment: return
    failure := retry-out-of-memory_:
      broker.state_.detach session generation Time.monotonic-us
          --graceful=(is-graceful or broker.machine_.is-stopping)
    if failure: broker.client-failed_ failure

class Serving_ extends State:
  client/ServedClient_
  connection/PacketConnection_
  request/ConnectPacket
  attached/AttachedSession_

  constructor .client .connection .request .attached:
    own connection
    // Closed first.
    own attached

  enter:
    failure := retry-out-of-memory_: run --background:: guard-task_ (:: serve_): become (Gone_ client it)
    if failure: become (Gone_ client failure)

  serve_ -> none:
    broker := client.broker
    failure := catch:
      retry-out-of-memory_: broker.logger_.debug "client connected" --tags={"client": client.printable-id}
      connection.write (broker.connack_ request attached.attachment connection)
      // Not before CONNACK, which must be the first packet.
      run --background:: guard-task_ (:: write_): become (Gone_ client it)
      defer: | is-exception exception |
        if is-exception and is-active: broker.farewell_ request connection exception.value
      broker.serve_ this
    retry-out-of-memory_: become (Gone_ client failure)

  write_ -> none:
    broker := client.broker
    failure := catch:
      broker.write-deliveries_ attached.session attached.generation connection
      broker.farewell_ request connection (ConnectionError "REPLACED_CONNECTION" null)
    // Other failures mean that the client can't be reached. The reader finds out why.
    if failure is not StorageError: failure = null
    retry-out-of-memory_: become (Gone_ client failure)

class Gone_ extends State:
  client/ServedClient_
  failure/any
  constructor .client .failure:

  enter:
    broker := client.broker
    if failure: broker.client-failed_ failure --client=client
    retry-out-of-memory_: broker.machine_.remove client
