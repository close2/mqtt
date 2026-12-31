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
  /**
  What this operation has replaced, in case that it has to be undone.

  The $PublishPacket of a message with QoS 2 whose $packet is a $PubRelPacket: a broker that
    lost the session might also have lost the message. Or the earlier $SubscribePacket for
    the same filter, which is still valid if the broker rejects this operation.
  */
  replaced/Packet? := null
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
Created_    --> Connecting_
Connecting_ --> Online_, Waiting_
Online_     --> Closing_, Lost_
Lost_       --> Waiting_
Waiting_    --> Connecting_
any state   --> Closed_
```

Connecting_, Connected_, and Waiting_ are inside of Running_. Online_, Closing_ and Lost_ are
  inside of Connected_, which owns the connection.

Nothing waits for the network in an event. That only happens in the tasks of the states. But the
  states close their connection in an event. So $Link.close must be fast.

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
  /** Set if a task closed the client when its state had already ended. */
  must-close/bool := false
  /** The task that reads from the current connection. */
  reader/Task? := null

  constructor .max-operations_ .max-bytes_ .max-incoming_ .max-incoming-bytes_:
    if max-operations_ < 1 or max-bytes_ < 1 or max-incoming_ < 1 or max-incoming-bytes_ < 1:
      throw "INVALID_ARGUMENT"
    start Created_

  state_ -> ClientState_: return current as ClientState_

  /** Whether the client is closing. Also works while an outer state is entered. */
  is-closing -> bool:
    state := current
    return state is ClientState_ and (state as ClientState_).is-closing

  is-own-task -> bool:
    self := Task.current
    return identical self worker or identical self reader

  begin client/Client -> none: event: state_.begin client

  close --force/bool -> none:
    failure := catch --unwind=(: it != "STATE_CHANGED"): event: state_.close --force=force
    // The state of the current task is being left, almost always because the client closes.
    if failure: must-close = true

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

  /** Returns what the $convert block makes of the next message. If it throws, then nothing is lost. */
  receive [convert] -> Message?:
    return event:
      await: current is Closed_ or not incoming_.is-empty
      if incoming_.is-empty:
        state_.check-failure
        null
      else:
        message/PublishPacket := incoming_.first
        result/Message := convert.call message
        // Restarting a timer can run out of memory, but doing so twice is harmless.
        state_.message-taken
        incoming_.remove-first
        incoming-count_--
        incoming-bytes_ -= message.content-size
        has-stalled_ = false
        result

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

class Created_ extends ClientState_:
  name: return "created"
  begin client/Client: become (Connecting_ (Running_ client))
  close --force/bool: become (Closed_ null)

/** The client works until it is closed, or fails for good. */
class Running_ extends State:
  client/Client
  constructor .client:

  leave: client.forget-session_

  /** Also called for failures of the inner states. */
  failed exception/any -> bool:
    if (machine as ClientMachine_).is-closing:
      become (Closed_ null)
    else if is-memory-error_ exception:
      // Leaving the state releases memory, and accepted operations stay pending.
      become (Waiting_ this (Duration --ms=100) --attempt=0)
    else:
      become (Closed_ exception)
    return true

  /** Leaves the $state because of a $failure. Connects again after some time if that makes sense. */
  try-again state/State failure/any --attempt/int -> none:
    // If the application is just closing the client, then this isn't a failure.
    if failure == "STATE_CHANGED" and (retry-out-of-memory_: state.event: null) == "STATE_CHANGED": return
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
    change-failure := retry-out-of-memory_: state.event:
      // The application might have closed the client while this task was logging.
      is-closing := (state.machine as ClientMachine_).is-closing
      state.become
          is-closing
              ? (Closed_ null)
              : delay ? (Waiting_ this delay --attempt=attempt + 1) : (Closed_ failure)
    // Without another state, nobody would go on. So $failed must decide.
    if change-failure and change-failure != "STATE_CHANGED": throw change-failure

class Waiting_ extends ClientState_:
  outer/Running_
  delay/Duration
  attempt/int
  constructor .outer .delay --.attempt:
  name: return "reconnecting"
  close --force/bool: become (Closed_ null)

  enter:
    after --us=delay.in-us:: become (Connecting_ outer --attempt=attempt)

class Connecting_ extends ClientState_:
  outer/Running_
  attempt/int
  constructor .outer --.attempt=0:
  name: return "connecting"
  close --force/bool: become (Closed_ null)

  enter:
    if (machine as ClientMachine_).must-close: become (Closed_ null)
    else: run --background:: connect_

  connect_ -> none:
    (machine as ClientMachine_).worker = Task.current
    client := outer.client
    connection/PacketConnection_? := null
    defer: if connection: connection.close
    failure := catch:
      connection = client.open-connection_
      keep-alive := client.open-session_ connection
      next := Online_ (Connected_ outer connection --keep-alive=keep-alive --attempt=attempt)
      become next
      // Now owned by the next state. If there wasn't enough memory for the call, then it isn't.
      connection = null
    if failure:
      // Now, since logging in `try-again` can take some time.
      if connection: connection.close
      connection = null
      outer.try-again this failure --attempt=attempt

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
  /** Whether the current packet of the reader was handed over. */
  is-added_/bool := false
  /** Whether it's the turn of the operations. Neither kind of event can starve the other. */
  prefer-operation_/bool := false
  /** When the reader last handed over a packet, or the application made room for it. */
  last-progress/int := 0
  /** Set if this connection can't continue. */
  failure_/any := null
  /** Either $Reading_ or $Paused_. */
  reader_/Region? := null

  constructor .outer .connection --.keep-alive --.attempt: own connection

  enter:
    last-progress = Time.monotonic-us
    reader_ = region Reading_
    run --background:: read_

  /**
  The broker didn't get an acknowledgment for the packets that weren't handled yet, and sends
    them again.
  */
  leave: while not packets_.is-empty: release_ packets_.remove-first

  root_ -> ClientMachine_: return machine as ClientMachine_
  is-closing -> bool: return root_.is-closing
  is-paused -> bool: return reader_.current is Paused_

  read_ -> none:
    root_.reader = Task.current
    while true:
      packet/Packet? := null
      failure := catch: packet = connection.read
      // The owner waits for this event. Without it, an acknowledgment would be lost.
      event-failure/any := null
      is-added_ = false
      while true:
        event-failure = retry-out-of-memory_: received_ (PacketEvent_ packet --failure=failure)
        if not is-memory-error_ event-failure: break
      if failure or event-failure or not packet: return

  /**
  Hands a packet of the reader to the owner.

  Waits while there isn't enough room. Can be repeated if it runs out of memory.
  */
  received_ received/PacketEvent_ -> none:
    // The end of an earlier event might have failed.
    if is-added_: return
    root := root_
    if received.bytes > root.max-incoming-bytes_:
      // Waiting would not help.
      message := received.packet as PublishPacket
      received = PacketEvent_ (SkippedMessagePacket --qos=message.qos --packet-id=message.packet-id)
    is-done := event:
      last-progress = Time.monotonic-us
      if is-closing: true
      else if has-room_ received:
        add_ received
        true
      else:
        if received.is-message and not is-paused: reader_.current.become (Paused_ this)
        false
    if is-done: return
    event:
      await: is-closing or has-room_ received
      if is-closing: return
      if is-paused: reader_.current.become Reading_
      add_ received

  add_ received/PacketEvent_ -> none:
    packets_.add received
    if received.is-message: root_.charge_ received
    else: control-events_++
    is-added_ = true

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
    // The connection might have failed in the meantime.
    if root_.current is Lost_: return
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
    retry-out-of-memory_: client.logger_.info "connected" --tags={"session-present": client.is-resumed_}
    failure := catch --unwind=(: it == "STATE_CHANGED"):
      defer: | is-exception exception |
        if is-exception: client.report-failure_ connection exception.value
      client.exchange-packets_ this (KeepAlive_ keep-alive since)
    is-done := false
    // Not only when $Running_.try-again has logged the failure, since that can take some time.
    retry-out-of-memory_: event:
      is-done = is-closing
      become (is-done ? (Closed_ null) : (Lost_ this))
    if is-done: return
    is-stable := Time.monotonic-us - since >= client.retry_.stable-after.in-us
    outer.try-again this failure --attempt=(is-stable ? 0 : attempt)

  /**
  Returns the next event for the owner: an $Operation_ or a $PacketEvent_.

  If $operations is false, then only returns packets.
  If $publishes is false, then the broker doesn't accept any message with QoS 1 or 2 now. All
    other operations can overtake them, but messages stay in order.
  If $has-older is true, then older messages than the ones in the queue still have to be sent again.

  Returns null when the client is closing, and at the $deadline or earlier.
  A message is in the inbox when this method returns.
  */
  next --deadline/int? --operations/bool --publishes/bool --has-older/bool -> any:
    return event:
      await --deadline=deadline: is-closing or failure_ or has-event_ operations publishes has-older
      if is-closing: return null
      if failure_: throw failure_
      take-event_ operations publishes has-older

  take-event_ operations/bool publishes/bool has-older/bool -> any:
    queue := root_.operations_
    ready := operations ? (ready-operation_ publishes has-older) : null
    if ready and (prefer-operation_ or packets_.is-empty):
      prefer-operation_ = false
      return queue.remove --at=ready
    if packets_.is-empty: return null
    prefer-operation_ = true
    received/PacketEvent_ := packets_.remove-first
    if received.is-message: root_.deliver_ received
    else: control-events_--
    return received

  has-event_ operations/bool publishes/bool has-older/bool -> bool:
    return not packets_.is-empty or (operations and (ready-operation_ publishes has-older) != null)

  /** The index of the first operation that can be sent, or null. See $next. */
  ready-operation_ publishes/bool has-older/bool -> int?:
    queue := root_.operations_
    if publishes: return queue.is-empty ? null : 0
    is-first := not has-older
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
    timer_ = after --us=connected.keep-alive.in-us:: connected.stalled

  message-taken: if timer_: timer_.restart --us=connected.keep-alive.in-us

class Online_ extends ClientState_:
  outer/Connected_
  constructor .outer:
  name: return "online"
  close --force/bool: become (force ? (Closed_ null) : (Closing_ outer))
  message-taken: outer.message-taken

  // Not in the outer state, so that the client is online when the owner calls it. The task belongs
  // to the outer state. So nothing that can fail may follow, since this method would run again.
  enter: outer.run --background:: outer.own_

/** The connection has failed. The owner still has to decide what happens next. */
class Lost_ extends ClientState_:
  outer/Connected_
  constructor .outer:
  name: return "reconnecting"
  close --force/bool: become (Closed_ null)

  enter: outer.connection.close

/** The owner still has to tell the broker that the client disconnects. */
class Closing_ extends ClientState_:
  outer/Connected_
  constructor .outer:
  name: return "closing"
  is-closing: return true
  close --force/bool: if force: become (Closed_ null)

  enter: after --us=outer.outer.client.timeout_.in-us:: become (Closed_ null)

  failed exception/any -> bool:
    become (Closed_ null)
    return true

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
