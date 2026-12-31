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
  /** The number of connections, including the one that can wait for its first packet. */
  max-clients_/int
  /** A $ServedClient_ for each connection. */
  clients_/List := []
  client-errors/int := 0
  last-client-error/any := null
  /** Why the broker stopped. */
  failure/any := null
  lifetime/Completion_ := Completion_
  /** Set before the listener is closed, so that the end of the accepting task isn't a failure. */
  must-stop/bool := false
  /** The task that accepts clients, or cleans up when the broker is stopping. */
  worker/Task? := null

  constructor .max-clients_: start Idle_

  state_ -> BrokerPhase_: return current as BrokerPhase_

  begin broker/Broker -> none: event: state_.begin broker
  is-stopping -> bool: return event: must-stop
  is-idle -> bool: return event: current is Idle_

  /** Stops the $broker, unless that has already happened. The $reason is null if nothing failed. */
  close broker/Broker --reason/any=null -> none:
    // If the state of the current task is being left, then the broker is already stopping.
    catch --unwind=(: it != "STATE_CHANGED"):
      event:
        if reason and not failure: failure = reason
        must-stop = true
      // First, since the change waits for the task that accepts clients.
      retry-out-of-memory_: broker.listener_.close
      event: if not state_.is-stopping: state_.become (Stopping_ broker)

  /** Returns false if the broker doesn't accept the $client. */
  add client/ServedClient_ -> bool:
    return event:
      if must-stop or clients_.size >= max-clients_: false
      else:
        clients_.add client
        true

  remove client/ServedClient_ -> none: event: clients_.remove client

  /** Counts the $failure of a client. Returns false if the broker is the reason for it. */
  report failure/any -> bool:
    return event:
      if must-stop: false
      else:
        client-errors++
        last-client-error = failure
        true

  /** Whether the current task belongs to the broker. */
  is-own-task -> bool:
    self := Task.current
    return event: identical self worker or (clients_.any: identical it.worker self or identical it.writer self)

abstract class BrokerPhase_ extends State:
  is-stopping -> bool: return false
  begin broker/Broker -> none: throw "ALREADY_STARTED"

class Idle_ extends BrokerPhase_:
  begin broker/Broker: become (Accepting_ broker)

class Accepting_ extends BrokerPhase_:
  broker/Broker
  constructor .broker:

  enter:
    run --background:: accept_
    broker.run-background_ this

  failed exception/any -> bool:
    broker.machine_.close broker --reason=exception
    return true

  accept_ -> none:
    broker.machine_.worker = Task.current
    failure := catch: broker.accept-clients_
    retry-out-of-memory_: broker.machine_.close broker --reason=failure

class Stopping_ extends BrokerPhase_:
  broker/Broker
  constructor .broker:
  is-stopping: return true

  enter: run --background:: finish_

  failed exception/any -> bool:
    become (Stopped_ exception)
    return true

  finish_ -> none:
    root := broker.machine_
    root.worker = Task.current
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
  /** The tasks that read and write. They call the code of the application, for example the store. */
  worker/Task? := null
  writer/Task? := null
  /** Whether the client disconnected on its own, and doesn't want its will to be published. */
  is-graceful/bool := false
  constructor .broker:

  disconnect -> none:
    event:
      state := current
      if not state: start (Gone_ this null)
      else if state is not Gone_: state.become (Gone_ this null)

  /** The identifier of the client for logs. A client must not be able to forge lines of the log. */
  printable-id -> string?: return printable_ id

class Handshaking_ extends State:
  client/ServedClient_
  connection/PacketConnection_
  constructor .client .connection: own connection

  enter: run --background:: handshake_

  failed exception/any -> bool:
    become (Gone_ client exception)
    return true

  handshake_ -> none:
    broker := client.broker
    client.worker = Task.current
    request/ConnectPacket? := null
    session/AttachedSession_? := null
    next/Serving_? := null
    is-released := false
    // The next state owns the session, but only if it is entered.
    defer: if session and not (next and next.is-active): session.close
    failure := catch:
      with-timeout broker.limits_.handshake-timeout:
        packet := connection.read --expected-kind=ConnectPacket.TYPE
        if not packet: throw (ConnectionError "CONNECTION_CLOSED" null)
        request = packet as ConnectPacket
        client.id = request.client-id
        connection.wire = broker.wire-for_ request
        broker.authorize_ request connection
      session = AttachedSession_ client
      session.attachment = broker.state_.attach request connection Time.monotonic-us
          --owner=(broker.owner_ request connection)
      // The session has a copy.
      request.last-will = null
      // The broker might have chosen it.
      client.id = session.attachment.session.id
      next = Serving_ client connection request session
      release connection
      is-released = true
      become-failure := retry-out-of-memory_: become next
      // If the first call failed, then the next state was closed, and the second call throws this.
      if become-failure == "STATE_REUSED": become-failure = "OUT_OF_MEMORY"
      if become-failure: throw become-failure
    if not failure or not is-active: return
    // Still needed for the answer.
    if is-released: own connection
    refusal := broker.refusal_ request failure
    // The client might be gone. The first failure is the interesting one.
    if refusal: catch: connection.write refusal
    if failure is NotAuthorizedError_:
      retry-out-of-memory_: broker.logger_.info "client not authorized" --tags={"client": client.printable-id}
      failure = null
    retry-out-of-memory_: become (Gone_ client failure)

/** Detaches the connection from its session when it is closed. */
class AttachedSession_:
  client/ServedClient_
  attachment/Attachment_? := null
  is-closed_/bool := false
  constructor .client:

  session -> BrokerSession_: return attachment.session
  generation -> int: return attachment.generation

  /** Can be called more than once. */
  close -> none:
    if not attachment or is-closed_: return
    broker := client.broker
    failure := retry-out-of-memory_:
      broker.state_.detach session generation Time.monotonic-us
          --graceful=(client.is-graceful or broker.machine_.is-stopping)
    if failure: broker.client-failed_ failure
    is-closed_ = true

class Serving_ extends State:
  client/ServedClient_
  connection/PacketConnection_
  request/ConnectPacket
  attached/AttachedSession_

  constructor .client .connection .request .attached:
    own connection
    // Closed first.
    own attached

  enter: run --background:: serve_

  failed exception/any -> bool:
    become (Gone_ client exception)
    return true

  serve_ -> none:
    client.worker = Task.current
    broker := client.broker
    failure := catch:
      retry-out-of-memory_: broker.logger_.debug "client connected" --tags={"client": client.printable-id}
      connection.write (broker.connack_ request attached.attachment connection)
      // Not before CONNACK, which must be the first packet.
      run --background:: write_
      defer: | is-exception exception |
        if is-exception and is-active: broker.farewell_ request connection exception.value
      broker.serve_ this
    finish_ failure

  write_ -> none:
    client.writer = Task.current
    broker := client.broker
    failure := catch:
      broker.write-deliveries_ attached.session attached.generation connection
      broker.farewell_ request connection (ConnectionError "REPLACED_CONNECTION" null)
    finish_ failure

  finish_ failure/any -> none:
    // A client that has a newer connection hasn't failed.
    is-replaced := attached.session.generation != attached.generation
    if is-replaced and failure is not StorageError: failure = null
    retry-out-of-memory_: become (Gone_ client failure)

class Gone_ extends State:
  client/ServedClient_
  failure/any
  constructor .client .failure:

  enter:
    broker := client.broker
    // The writer can fail while the reader still finds the DISCONNECT of the client.
    is-relevant := not client.is-graceful or failure is StorageError
    if failure and is-relevant: broker.client-failed_ failure --client=client
    retry-out-of-memory_: broker.machine_.remove client
