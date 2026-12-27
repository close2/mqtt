// Copyright (C) 2026 Toit contributors.
// Use of this source code is governed by an MIT-style license that can be
// found in the LICENSE file.

import statemachine show *

import .client
import .completion_
import .errors
import .link
import .packets
import .retry

/** A complete incoming message, owned by its receiver. */
class Message:
  topic/string
  payload/ByteArray
  qos/int
  retain/bool
  duplicate/bool
  constructor packet/PublishPacket:
    topic = packet.topic
    payload = packet.payload
    qos = packet.qos
    retain = packet.retain
    duplicate = packet.duplicate

class Operation_:
  /**
  The packet to send, and to send again after reconnecting.

  Once the broker owns a message with QoS 2, this is the $PubRelPacket.
  */
  packet/Packet := ?
  /** Whether the packet was given an identifier, and might have been written. */
  registered/bool := false
  /** Whether this message counts as unacknowledged for the broker of the current connection. */
  in-flight/bool := false
  receipt/Completion_ := Completion_
  bytes/int
  internal/bool
  constructor .packet .bytes --.internal=false:

/** A packet that the reader hands over, or the reason that there won't be another one. */
class PacketEvent_:
  packet/Packet?
  failure/any
  constructor .packet --.failure=null:

  is-message -> bool: return packet is PublishPacket

  /** The number of bytes that are charged to the inbox. */
  bytes -> int:
    return is-message ? (packet as PublishPacket).content-size : 0

/**
The state of a client, and everything that survives a connection.

```
Created_ --> Running_ --------------------------------> Closed_
              Connecting_ --> Connected_ --> Waiting_
                               Online_ --> Closing_
```

Connecting_, Connected_, and Waiting_ are inside of Running_. Online_ and Closing_ are inside of
  Connected_, which owns the connection.

No network or user callback runs in an event. That only happens in the tasks of the states.

Accepted operations remain charged until completion, including while disconnected.
  All blocking predicates include $ClientState_.is-closing.

Incoming messages are charged to the inbox when the reader hands them over, and stay
  charged until the application takes them.
*/
class ClientMachine_ extends Machine:
  /** Brokers usually have at most 10 to 100 unacknowledged messages for each client. */
  static MAX-UNRELEASED ::= 256

  max-operations_/int
  max-bytes_/int
  max-incoming_/int
  max-incoming-bytes_/int
  /** Accepted operations that no connection has taken yet. */
  operations_/Deque := Deque
  /** All operations that aren't completed. */
  active_/List := []
  bytes_/int := 0
  /** The inbox: a $PublishPacket for each complete message. */
  incoming_/Deque := Deque
  /** The number and size of the messages in $incoming_, and in the queue of the connection. */
  incoming-count_/int := 0
  incoming-bytes_/int := 0
  /**
  The identifiers of messages with QoS 2 that the broker might send again.

  They belong to the session, and are kept while there is no connection.
  */
  unreleased_/Set := {}
  /** Whether a connection was given up since the application last took a message. */
  has-stalled_/bool := false
  last-connection-error/any := null
  lifetime/Completion_ := Completion_
  /** The task that currently works for the client, and calls the code of the application. */
  worker/Task? := null

  constructor .max-operations_ .max-bytes_ .max-incoming_ .max-incoming-bytes_:
    if max-operations_ < 1 or max-bytes_ < 1 or max-incoming_ < 1 or max-incoming-bytes_ < 1:
      throw "INVALID_ARGUMENT"
    start Created_

  state_ -> ClientState_: return current as ClientState_

  begin client/Client -> none: event: state_.begin client
  close --force/bool -> none: event: state_.close --force=force
  status -> string: return event: state_.name
  is-created -> bool: return event: current is Created_
  is-online -> bool: return event: current is Online_

  submit bytes/int [create] -> Receipt:
    if bytes > max-bytes_: throw (CapacityError "outgoing bytes")
    return event:
      await: state_.is-closing or (active_.size < max-operations_ and bytes_ + bytes <= max-bytes_)
      state_.check-open
      operation/Operation_ := create.call
      active_.add operation
      defer: | is-exception _ | if is-exception: active_.remove operation
      operations_.add operation
      bytes_ += bytes
      operation.receipt

  complete operation/Operation_ --value=null --failure=null -> none:
    event:
      // First, since this can run out of memory. The operation must not get lost.
      operation.receipt.complete value --failure=failure
      if not operation.internal and active_.contains operation:
        active_.remove operation
        bytes_ -= operation.bytes

  receive -> PublishPacket?:
    return event:
      await: current is Closed_ or not incoming_.is-empty
      if incoming_.is-empty:
        state_.check-failure
        null
      else:
        message/PublishPacket := incoming_.remove-first
        incoming-count_--
        incoming-bytes_ -= message.content-size
        has-stalled_ = false
        state_.message-taken
        message

  wait-online -> none:
    event:
      await: state_.is-closing or current is Online_
      state_.check-open

  /** Notes that the broker won't send the message again. Returns whether it was known. */
  release-message id/int -> bool:
    unreleased_.remove id --if-absent=: return false
    return true

  /** Forgets the messages of the last session. The identifiers now stand for different ones. */
  forget-unreleased -> none:
    unreleased_.clear

  has-room_ received/PacketEvent_ -> bool:
    return incoming-count_ < max-incoming_ and incoming-bytes_ + received.bytes <= max-incoming-bytes_

  charge_ received/PacketEvent_ -> none:
    incoming-count_++
    incoming-bytes_ += received.bytes

  release_ received/PacketEvent_ -> none:
    incoming-count_--
    incoming-bytes_ -= received.bytes

  /** Adds a message to the inbox, unless it has QoS 2 and was already there. */
  deliver_ received/PacketEvent_ -> none:
    message := received.packet as PublishPacket
    if message.qos == 2 and unreleased_.contains message.packet-id:
      release_ received
      return
    // If there isn't enough memory, then the broker must send the message again.
    defer: | is-exception _ |
      if is-exception:
        release_ received
        if message.qos == 2: unreleased_.remove message.packet-id
    if message.qos == 2:
      if unreleased_.size >= MAX-UNRELEASED: throw (CapacityError "unreleased messages")
      unreleased_.add message.packet-id
    incoming_.add message

  /** Completes everything that somebody might wait for. */
  finish_ failure/any -> none:
    operation-failure := failure or MqttError "CLIENT_CLOSED"
    active_.do: it.receipt.complete --failure=operation-failure
    active_.clear
    operations_.clear
    bytes_ = 0
    lifetime.complete --failure=failure

/** A state without inner states. */
abstract class ClientState_ extends State:
  abstract name -> string
  abstract close --force/bool -> none
  is-closing -> bool: return false
  begin client/Client -> none: throw "ALREADY_STARTED"
  message-taken -> none:
  check-failure -> none:
  check-open -> none: if is-closing: throw (MqttError "CLIENT_CLOSED")

/** Runs the $code in a task of the $state. Closes the client if there isn't enough memory for the task. */
run-or-close_ state/State code/Lambda -> none:
  failure := retry-out-of-memory_:
    state.run --background:: guard-task_ code: state.become (Closed_ it)
  if failure: state.become (Closed_ failure)

class Created_ extends ClientState_:
  name: return "created"
  begin client/Client: become (Connecting_ (Running_ client))
  close --force/bool: become (Closed_ null)

/** The client works until it is closed, or fails for good. */
class Running_ extends State:
  client/Client
  constructor .client:

  leave: client.forget-session_

  /** Leaves the $state because of a $failure. Connects again after some time if that makes sense. */
  try-again state/State failure/any --attempt/int -> none:
    delay/Duration? := null
    bookkeeping-failure := retry-out-of-memory_:
      if is-memory-error_ failure: failure = ConnectionError "OUT_OF_MEMORY" failure
      if not failure: failure = ConnectionError "CONNECTION_CLOSED" null
      (state.machine as ClientMachine_).last-connection-error = failure
      delay = client.retry_.delay failure attempt
    // The application was faster, and has closed the client.
    if bookkeeping-failure == "STATE_CHANGED": return
    if bookkeeping-failure: failure = bookkeeping-failure
    if delay: retry-out-of-memory_: client.logger_.warn "not connected" --tags={"error": failure, "retry-in": delay}
    else: retry-out-of-memory_: client.logger_.error "client failed" --tags={"error": failure}
    // Closing the connection releases memory, and accepted operations stay pending.
    retry-out-of-memory_:
      state.become (delay ? (Waiting_ this delay --attempt=attempt + 1) : (Closed_ failure))

class Waiting_ extends ClientState_:
  outer/Running_
  delay/Duration
  attempt/int
  constructor .outer .delay --.attempt:
  name: return "reconnecting"
  close --force/bool: become (Closed_ null)

  enter:
    failure := retry-out-of-memory_:
      after --us=delay.in-us:: become (Connecting_ outer --attempt=attempt)
    if failure: become (Closed_ failure)

class Connecting_ extends ClientState_:
  outer/Running_
  attempt/int
  constructor .outer --.attempt=0:
  name: return "connecting"
  close --force/bool: become (Closed_ null)

  enter: run-or-close_ this:: connect_

  connect_ -> none:
    (machine as ClientMachine_).worker = Task.current
    client := outer.client
    connection/PacketConnection_? := null
    defer: if connection: connection.close
    failure := catch:
      connection = client.open-connection_
      keep-alive := client.open-session_ connection
      next := Online_ (Connected_ outer connection --keep-alive=keep-alive --attempt=attempt)
      connection = null  // Now owned by the next state.
      become next
    if failure: outer.try-again this failure --attempt=attempt

/** Owns the connection. */
class Connected_ extends State:
  static MAX-CONTROL-EVENTS_ ::= 16

  outer/Running_
  connection/PacketConnection_
  keep-alive/Duration
  attempt/int
  since/int ::= Time.monotonic-us
  /** The $PacketEvent_ objects that weren't handled yet. */
  packets_/Deque := Deque
  control-events_/int := 0
  /** Whether it's the turn of the operations. Neither kind of event can starve the other. */
  prefer-operation_/bool := false
  /** When the reader last handed over a packet, or the application made room for it. */
  last-progress/int := 0
  /** Set if this connection can't continue. */
  failure_/any := null
  /** Either $Reading_ or $Paused_. */
  reader_/Region? := null
  /** Wakes the owner when it has to do something. */
  timer_/Timeout? := null
  wakeup-at_/int? := null

  constructor .outer .connection --.keep-alive --.attempt: own connection

  enter:
    last-progress = Time.monotonic-us
    failure := retry-out-of-memory_:
      if not reader_: reader_ = region Reading_
      if not timer_: timer_ = after:: wakeup-at_ = null
    if failure: become (Closed_ failure)
    else: run-or-close_ this:: read_

  /**
  The broker didn't get an acknowledgment for the packets that weren't handled yet, and sends
    them again.
  */
  leave: while not packets_.is-empty: release_ packets_.remove-first

  root_ -> ClientMachine_: return machine as ClientMachine_
  is-closing -> bool: return root_.state_.is-closing
  is-paused -> bool: return reader_.current is Paused_

  read_ -> none:
    while true:
      packet/Packet? := null
      failure := catch: packet = connection.read
      // The owner waits for this event.
      failure = retry-out-of-memory_: received_ (PacketEvent_ packet --failure=failure)
      if failure or not packet: return

  /**
  Hands a packet of the reader to the owner.

  Waits while there isn't enough room.
  */
  received_ received/PacketEvent_ -> none:
    root := root_
    if received.bytes > root.max-incoming-bytes_:
      // Waiting would not help.
      message := received.packet as PublishPacket
      received = PacketEvent_ (SkippedMessagePacket --qos=message.qos --packet-id=message.packet-id)
    event:
      last-progress = Time.monotonic-us
      if received.is-message and not root.has-room_ received and not is-paused:
        reader_.current.become (Paused_ this)
    event:
      await: is-closing or has-room_ received
      if is-closing: return
      packets_.add received
      if received.is-message: root.charge_ received
      else: control-events_++
      if is-paused: reader_.current.become Reading_

  has-room_ received/PacketEvent_ -> bool:
    return received.is-message ? root_.has-room_ received : control-events_ < MAX-CONTROL-EVENTS_

  release_ received/PacketEvent_ -> none:
    if received.is-message: root_.release_ received
    else: control-events_--

  message-taken -> none:
    if not is-paused: return
    last-progress = Time.monotonic-us
    (reader_.current as Paused_).message-taken

  /** Called if the reader waited for the whole keep-alive interval. */
  stalled -> none:
    failure_ = CapacityError "incoming messages"
    // If this already happened, and the application still hasn't taken a message, then
    // it probably waits for an operation whose acknowledgment is behind the unread
    // messages. Another connection would not help. This error ends the client.
    if not root_.has-stalled_: failure_ = ConnectionError "CONSUMER_STALLED" failure_
    root_.has-stalled_ = true

  /** The task that writes. It handles all operations and packets. */
  own_ -> none:
    root_.worker = Task.current
    client := outer.client
    retry-out-of-memory_: client.logger_.info "connected"
    failure := catch:
      defer: | is-exception exception |
        if is-exception: client.report-failure_ connection exception.value
      client.exchange-packets_ this (KeepAlive_ keep-alive since)
    is-done := false
    retry-out-of-memory_:
      is-done = event: is-closing
      if is-done: become (Closed_ null)
    if is-done: return
    is-stable := Time.monotonic-us - since >= client.retry_.stable-after.in-us
    outer.try-again this failure --attempt=(is-stable ? 0 : attempt)

  /**
  Returns the next event for the owner: an $Operation_ or a $PacketEvent_.

  If $operations is false, then only returns packets.
  If $publishes is false, then the broker doesn't accept any message with QoS 1 or 2 now. All
    other operations can overtake them, but messages stay in order.

  Returns null when the client is closing, and at the $deadline or earlier.
  A message is in the inbox when this method returns.
  */
  next --deadline/int? --operations/bool --publishes/bool -> any:
    if deadline and (not wakeup-at_ or deadline < wakeup-at_):
      timer_.restart --us=(max 0 (deadline - Time.monotonic-us))
      wakeup-at_ = deadline
    return event:
      await: is-closing or failure_ or (deadline and not wakeup-at_) or has-event_ operations publishes
      if is-closing: return null
      if failure_: throw failure_
      take-event_ operations publishes

  take-event_ operations/bool publishes/bool -> any:
    queue := root_.operations_
    ready := operations ? (ready-operation_ publishes) : null
    if ready and (prefer-operation_ or packets_.is-empty):
      prefer-operation_ = false
      return queue.remove --at=ready
    if packets_.is-empty: return null
    prefer-operation_ = true
    received/PacketEvent_ := packets_.remove-first
    if received.is-message: root_.deliver_ received
    else: control-events_--
    return received

  has-event_ operations/bool publishes/bool -> bool:
    return not packets_.is-empty or (operations and (ready-operation_ publishes) != null)

  /** The index of the first operation that can be sent, or null. See $next. */
  ready-operation_ publishes/bool -> int?:
    queue := root_.operations_
    if publishes: return queue.is-empty ? null : 0
    is-first := true
    queue.size.repeat: | index/int |
      packet := (queue[index] as Operation_).packet
      if packet is not PublishPacket: return index
      if is-first and (packet as PublishPacket).qos == 0: return index
      is-first = false
    return null

/** The reader waits for the connection. */
class Reading_ extends State:

/**
The inbox is full. The reader waits for the application.

It holds one message in its hands, and doesn't read from the connection. All other packets
  are for the owner, which never waits for the application. They only need a small queue,
  and a full inbox doesn't delay those that arrived before the reader had to wait.
*/
class Paused_ extends State:
  connected/Connected_
  timer_/Timeout? := null
  constructor .connected:

  enter:
    if connected.keep-alive.is-zero: return
    retry-out-of-memory_:
      timer_ = after --us=connected.keep-alive.in-us:: connected.stalled

  message-taken: if timer_: timer_.restart --us=connected.keep-alive.in-us

class Online_ extends ClientState_:
  outer/Connected_
  constructor .outer:
  name: return "online"
  close --force/bool: become (force ? (Closed_ null) : (Closing_ outer))
  message-taken: outer.message-taken

  // Not in the outer state, so that the client is online when the owner calls it.
  enter: run-or-close_ outer:: outer.own_

/** The owner still has to tell the broker that the client disconnects. */
class Closing_ extends ClientState_:
  outer/Connected_
  constructor .outer:
  name: return "closing"
  is-closing: return true
  close --force/bool: if force: become (Closed_ null)

  enter:
    failure := retry-out-of-memory_:
      after --us=outer.outer.client.timeout_.in-us:: become (Closed_ null)
    if failure: become (Closed_ null)

class Closed_ extends ClientState_:
  /** Null if the client was closed by the application. */
  failure/any
  constructor .failure:
  name: return failure ? "failed" : "closed"
  is-closing: return true
  close --force/bool:
  enter: retry-out-of-memory_: (machine as ClientMachine_).finish_ failure
  check-failure: if failure: throw failure
  check-open: throw (failure or MqttError "CLIENT_CLOSED")
