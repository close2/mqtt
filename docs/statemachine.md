# With the statemachine package

This branch is for a comparison, and isn't meant to be merged. The client and the broker have the
same behavior and API as in `mqtt/25-audit-findings`, but use the package
[`statemachine`](https://github.com/close2/toit-statemachine) for everything that has a state:

| Machine | States |
|---|---|
| [`ClientMachine_`](../src/client_machine_.toit) | Created, Connecting, Connected (Online, Closing, Lost), Waiting, Closed. A region of Connected: Reading, Paused |
| [`BrokerMachine_`](../src/broker_machine_.toit) | Idle, Accepting, Stopping, Stopped |
| [`ServedClient_`](../src/broker_machine_.toit), for each connection | Handshaking, Serving, Gone |

They replace `ClientState_`, `BrokerTasks_`, and the code that starts and cleans up tasks.

These parts didn't change, since they have no states: packets, codecs, and the bookkeeping of messages. The main loop of
the client is almost the same, but the time limit for an application that doesn't take its messages is now a timer of
`Paused_`. The sessions of the broker do have states (attached or not), but routing a message needs all of
them at once, and a region can't be removed before its outer state ends. So `BrokerState_` is still a monitor.

Three details are different:

- When a connection of the broker ends, then the broker first detaches the session, which can publish the last will, and
  then closes the connection. The version with monitors does it the other way round.
- While the reader of the client is paused, only the timer of `Paused_` checks the connection. It starts again when the
  application takes a message. A missing PINGRESP doesn't matter during that time.
- `Client.close` also waits until the task that reads has ended.

## What is better

- **Fields that can't be wrong.** These are gone: `started_`, `stopping`, `terminal_`, `online_`, `paused`,
  `connected-since_`, `connection_`, the generation of packets, and the code that resets them. They are states, or
  fields of the state for one connection. A few fields remain, like the two tasks: a call of `close` has to know
  whether it comes from the client itself.
- **Late events.** A reader whose connection is gone can't change anything. The package takes care of that.
- **Cleanup.** The states own the connection and the session. `release_` of the broker and `release-connection_` of the
  client aren't needed.
- **Waiting without a task.** The delay between two connection attempts, and the time limit for closing, are timers.
- **The lifetime can be read** from the list of the states.

## What is worse

64-bit host, `-O2`, SDK built from master at f11379eea9. "First" is this branch with version 1.0.0 of the package (and
two fixes), "now" is with the [improved copy](../third_party/statemachine):

| | `monitor` | First | Now |
|---|---|---|---|
| Lines of code (client, broker, and what they need) | 1,515 | 1,655 | 1,649 |
| Program: client | 78.9 KB | 86.1 KB | 87.6 KB |
| Program: broker | 62.6 KB | 66.4 KB | 67.5 KB |
| Program: client for MQTT 5 | 85.2 KB | 92.4 KB | 93.9 KB |
| Program: broker for MQTT 5 | 72.3 KB | 76.4 KB | 77.5 KB |
| Memory: client that isn't started | 1.2 KB | 1.0 KB | 1.1 KB |
| Memory: connected client, with its side in the broker | 12.9 KB | 19.4 KB | 14.6 KB |
| Publish with QoS 1, and receive it again | 0.30 ms | 0.37 ms | 0.36 ms |
| Lose the connection, connect again, and publish | 0.41 ms | 0.70 ms | 0.61 ms |

Programs are stripped snapshots, compiled with a development SDK. The connections are in memory, without a network.
Times are the best of 9 runs.

With the compiler of the branch `devirtualize` (which contains toitlang/toit#3849), both versions get faster by about the
same factor: 0.28 and 0.34 ms for QoS 1, 0.39 and 0.58 ms for connecting again. The memory is the same.

**Two machines can block each other** if each calls the other one in an event. With one monitor that can't happen. The
broker only avoids it by a rule: a connection may call the broker, but not the other way round.

**Closing a connection belongs to the change of the state.** So `publish` or `connection-state` can wait for the `close`
of a slow `Link`. The version with a monitor closes it without holding the monitor.

**A task must react to its cancelation.** The package first waits for the tasks of a state, and then closes what the state
owns. So `Link.read` and `Connector.open` must end if their task is canceled, as those of this library do. With the monitor
it's enough for a link if `Link.close` ends it.

## A full heap

A stress test fills the heap again and again, with 20 rounds for each run:

| | `monitor` | First | Now |
|---|---|---|---|
| Client | all runs finish | all 8 runs end the program | more than 1,000 runs finish |
| Broker | all runs finish | 2 of 8 runs hang, 4 lose connection slots | 12 runs finish, nothing is lost |

The package needs memory to end a task, to fire a timer, and to change a state. If one of these steps failed, then nobody
could repeat it from the outside. Now the package does that itself.

## Changes of the package

The first two have their own PRs in the repository of the package. The next four are in its branch `full-heap`, and the
last ones in `audit-findings`. This branch contains a copy of the latter.

1. A state can be left while its task waits in `await`. Before, both waited for each other forever.
2. `run --background`. Otherwise a program that forgets to close the client never ends.
3. It keeps working when the memory runs out for a while. It repeats its own steps. If `enter` fails, then it ends what
   `enter` has added, and calls it again.
4. `failed` of a state handles the exceptions of `enter`, `run` and `after`, also those of the inner states.
5. `await --deadline`, instead of a timer that only wakes the task.
6. A timer doesn't need a new task if there are no other timers.
7. `after --background`, for timers that must not keep the program running.
8. `await` throws in `enter`, `leave` and `failed`, where it would wait forever.
9. The steps of a change can also be repeated if there isn't even memory for a call.

This makes changing a state slower (2.8 instead of 1.7 µs), and a machine larger (144 instead of 86 bytes).

Still open: a region can't be removed.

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

The states make the lifetime of the client and the broker easier to follow, and with the changes of the package this
version is as stable as the original in the stress tests. But it is still larger and slower, since most of the code isn't
about states. For this package I would keep the monitors. For a program with more states, and less traffic, the
package is a good choice.
