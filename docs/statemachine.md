# With the statemachine package

This branch is for a comparison, and isn't meant to be merged. The client and the broker have the
same behavior and API as in `mqtt/23-internal-libraries`, but use the package
[`statemachine`](https://github.com/close2/toit-statemachine) for everything that has a state:

| Machine | States |
|---|---|
| [`ClientMachine_`](../src/client_machine_.toit) | Created, Connecting, Connected (Online, Closing), Waiting, Closed. A region of Connected: Reading, Paused |
| [`BrokerMachine_`](../src/broker_machine_.toit) | Idle, Accepting, Stopping, Stopped |
| [`ServedClient_`](../src/broker_machine_.toit), for each connection | Handshaking, Serving, Gone |

They replace `ClientState_`, `BrokerTasks_`, and the code that starts and cleans up tasks.

These parts didn't change, since they have no states: packets, codecs, the main loop of the client, and the
bookkeeping of messages. The sessions of the broker do have states (attached or not), but routing a message needs all of
them at once, and a region can't be removed before its outer state ends. So `BrokerState_` is still a monitor.

## What is better

- **Fields that can't be wrong.** These are gone: `started_`, `stopping`, `terminal_`, `online_`, `paused`,
  `connected-since_`, `reader_`, `owner_`, `connection_`, the generation of packets, and the code that resets
  them. They are states, or fields of the state for one connection.
- **Late events.** A reader whose connection is gone can't change anything. The package takes care of that.
- **Cleanup.** The states own the connection and the session. `release_` of the broker and `release-connection_` of the
  client aren't needed.
- **Waiting without a task.** The delay between two connection attempts, and the time limit for closing, are timers.
- **The lifetime can be read** from the list of the states.

## What is worse

64-bit host, `-O2`:

| | `monitor` | `statemachine` |
|---|---|---|
| Lines of code (client, broker, and what they need) | 1,515 | 1,655 |
| Program: client | 78.8 KB | 86.1 KB |
| Program: broker | 62.4 KB | 66.4 KB |
| Program: client for MQTT 5 | 85.1 KB | 92.4 KB |
| Program: broker for MQTT 5 | 72.1 KB | 76.4 KB |
| Memory: client that isn't started | 1.2 KB | 1.0 KB |
| Memory: connected client, with its side in the broker | 11.8 KB | 16.0 KB |
| Publish with QoS 1, and receive it again | 0.30 to 0.32 ms | 0.37 to 0.39 ms |
| Lose the connection, connect again, and publish | 0.43 to 0.47 ms | 0.70 to 0.78 ms |

Programs are stripped snapshots. The connections are in memory, without a network.

- **A full heap can end the program.** The package needs memory to end a task, to fire a timer, and to change a
  state. A stress test fills the heap again and again, with 8 seeds and 20 rounds each:

  | | `monitor` | `statemachine` |
  |---|---|---|
  | Client | all seeds finish | all 8 seeds end the program |
  | Broker | all seeds finish, no lost connection slots | 2 seeds hang, 4 of the others lose slots (8 in total) |

  In a much longer run (12,800 rounds) the broker of the original failed twice, too. I tried to repeat failed steps in the
  package: that fixed the broker in 160 rounds, but not the client. It isn't part of this branch.
- **Two machines can block each other** if each calls the other one in an event. With one monitor that can't
  happen. The broker only avoids it by a rule: a connection may call the broker, but not the other way round.

## Problems of the package

The first two are fixed in the [copy](../third_party/statemachine) in this branch, in one commit each:

1. **Deadlock:** if a state is left while its task waits in `await`, then both wait for each other forever. The
   first test with a pending `receive` or `publish` found it.
2. `run` had no `--background`. Every program that forgets to close the client would keep running.
3. `await` has no deadline. The client uses a timer that only wakes it.
4. `own` closes something once. If `close` throws, then the caller of an unrelated event gets the exception.
5. A region can't be removed.

## Compared to the syntax

There is no MQTT client with the rejected `statemachine` syntax, so this is only an estimate:

- It wouldn't need the methods that only forward an event to the current state, or `event:`.
- `enter` and `leave` would be the same.
- It has no `own`, no regions, and `after` only in an extension. The connection would have to be closed by hand,
  and `Paused` would be a field again.
- The size, the speed, and the memory for tasks are similar, according to the
  [measurements](https://github.com/close2/toit-pending-changes/blob/main/docs/statemachine-package.md). It would also
  need memory for changing the state.

## Conclusion

The states make the lifetime of the client and the broker easier to follow. But most of the
code isn't about states. For this package, I would keep the monitors: the program is smaller, needs
less memory for each connection, and copes much better with a full heap.
