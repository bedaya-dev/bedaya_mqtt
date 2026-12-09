# bedaya_mqtt

Typed, reliable MQTT for Dart: reconnect, offline queue, typed topics.
Built by Bedaya.

![How a reading travels from a device, through the broker, to a Flutter app](https://raw.githubusercontent.com/bedaya-dev/bedaya_mqtt/main/doc/images/flow-readme.gif)

`bedaya_mqtt` sits on top of [`mqtt_client`](https://pub.dev/packages/mqtt_client)
and adds the parts every IoT app ends up writing by hand:

- **Automatic reconnect** with exponential backoff and jitter, and every
  subscription restored afterwards.
- **Offline queue**: publish while offline, and messages are sent once the
  connection is back. Per topic you choose queue, drop or fail, so stale
  readings and late commands are never replayed.
- **Typed topics**: `Topic<T>` with `{param}` patterns. You get a `T`, not
  bytes. The built-in `Telemetry` is a flexible map of readings; define your
  own topic when your data has a fixed shape.
- **Two roles**: a *controller* that watches devices and sends commands, and
  a *device* that publishes data and answers them, with online/offline
  status and a Last Will.
- **Clean streams**: a bad payload from someone else on the broker is skipped
  and reported, and your stream keeps going.
- **Everywhere Dart runs**: Flutter (mobile and desktop), CLI scripts,
  servers and the web. Pure Dart, no Flutter dependency.
- **TLS**, including private CAs and client certificates.
- **Test helpers**: an in-memory broker, so your tests need no network.

## Install

```sh
dart pub add bedaya_mqtt
```

In a Flutter app, also read [Using in Flutter](#using-in-flutter): the app
needs network permissions, and release builds fail without them.

## Quick start

These snippets use `broker.hivemq.com`, a free public broker that **everyone
shares**. Pick your own `topicPrefix` (your name, or anything unique), and use
the same one in the controller and the device. Otherwise you may see other
people's devices, and they may switch your relay. A unique prefix only avoids
collisions; it does not protect anything. Before connecting real hardware,
read [Security](#security).

### Controller: watch a device and send it a command

```dart
import 'package:bedaya_mqtt/bedaya_mqtt.dart';

final client = BedayaClient(
  ClientConfig(host: 'broker.hivemq.com', topicPrefix: 'bedaya-yourname'),
);
await client.connect();

// A remote for one device: watch it and send it commands.
final fanRemote = client.device('living-room-fan');
fanRemote.status.listen((s) => print(s.online ? 'online' : 'offline'));
fanRemote.on(BedayaTopics.telemetry).listen((t) => print('temp: ${t['temp']}'));
// What the fan says it is. Show this, not the last command you sent.
fanRemote.state.listen((s) => print('relay: ${s.flag('relay')}'));

final ack = await fanRemote.send(Command.relay(on: true));
print(ack.ok ? 'command done' : 'failed: ${ack.error}');
```

### Device: publish data and answer commands

```dart
final client = BedayaClient(
  ClientConfig(host: 'broker.hivemq.com', topicPrefix: 'bedaya-yourname'),
);

// This program *is* the fan. Call asDevice before connect: it sets the
// Last Will, so the broker reports the fan offline if it drops off.
final fan = client.asDevice('living-room-fan');
await client.connect();

var relayOn = false;
// Report the state once after connecting, and after every change.
await fan.reportState(DeviceState({'relay': relayOn}));

fan.commands.listen((command) async {
  if (command.name == 'relay') {
    relayOn = command.params['on'] as bool;
    // ... switch the relay ...
    await fan.reportState(DeviceState({'relay': relayOn}));
    await fan.ack(command);
  } else {
    await fan.ack(command, error: 'unknown command');
  }
});

await fan.publish(BedayaTopics.telemetry, Telemetry({'temp': 24.5}));
```

The client publishes `online` when it connects and `offline` when it
disconnects. If the connection dies, the broker publishes `offline` for it
(the Last Will). That takes a while: the broker waits 1.5 × `keepAlive`,
about 45 seconds with the default of 30 seconds. Lower `keepAlive` to notice
sooner, at the cost of more traffic.

Give the device a version, and controllers can see which firmware (or app
version) each device runs, also while it is offline:

```dart
final fan = client.asDevice('living-room-fan', firmwareVersion: '1.2.0');
// status on the wire: {"online": true, "v": 1, "fw": "1.2.0"}
```

`v` is the version of the Bedaya contract (the topics and payloads) the
device speaks, `BedayaTopics.contractVersion`. It changes only for a change
that old devices can't handle, so an app can tell old and new boards apart
and talk to both. `fw` is free text the package doesn't read.

Runnable versions are in [`example/`](example/): `example.dart` runs both
roles in one program, and `simulated_device.dart` + `controller.dart` run in
two terminals.

### Common mistakes

- **`asDevice` after `connect`.** It throws: the Last Will has to be in the
  CONNECT message. Call `asDevice` first.
- **Different `topicPrefix` on the two sides.** Then they never see each
  other, with no error. Both must use the same prefix (and the same
  device id).
- **The same `clientId` on two clients.** The broker keeps kicking one off,
  so both reconnect forever. Leave `clientId` empty for a random one.
- **Not answering a command.** Every command needs `ack(command)`, even a
  failed one (`ack(command, error: ...)`), or `send` waits until its
  timeout.
- **A command to a device whose ack topic you may not read.** `send()`
  first subscribes to the device's ack topic and waits until the broker
  confirms it, so the ack can't be missed. If the broker refuses that
  subscription, `send()` throws `SubscriptionException` at once and the
  command is **not** sent. (Mosquitto accepts it instead, see "A stream
  that gets nothing" below, so there the command goes out and `send()`
  times out.)
- **Device ids with `/`, `+` or `#`.** They are MQTT topic levels and
  wildcards, so they are rejected. Use letters, digits, `-` and `_`.
- **Expecting every message to survive a dropped connection.** Two things
  decide it: the QoS (0 is "send and forget") and the topic's
  `OfflinePolicy` (`telemetry` and `status` are dropped while offline, on
  purpose). For your own data that must arrive, use a topic with QoS 1 and
  `OfflinePolicy.queue`, which is what `Topic.json` gives you by default.
  See [Delivery guarantees](#delivery-guarantees).
- **A stream that gets nothing, with an ACL on the broker.** Brokers
  handle a subscription their ACL refuses in two ways. Some answer with a
  failure code (SUBACK 0x80); that is reported on `client.errors` as a
  `SubscriptionException`. **Mosquitto accepts the subscription and then
  silently drops its messages**, so the client can't tell; the stream just
  gets nothing. If a stream stays silent, check the broker's ACL and its
  log first.
- **Showing the last command instead of the state.** A command can time
  out and still have worked, or never arrive; a device can be switched by
  hand or restart. Show what the device reports (`device(id).state` or
  `client.devices[id]?.state`), not what you last sent. See
  [Device state](#device-state).
- **One client acting as several devices.** A client can be only one
  device (`asDevice`), because the Last Will is per connection. A gateway
  for several boards needs one client per board.

## Topics

Topics are written without a prefix. The client adds
`ClientConfig.topicPrefix` (default `bedaya`) in front:

| Topic | On the wire | Payload |
|---|---|---|
| `BedayaTopics.telemetry` | `bedaya/{deviceId}/telemetry` | `Telemetry`: any readings, like `{"temp": 24.5}` |
| `BedayaTopics.status` | `bedaya/{deviceId}/status` | `DeviceStatus`: `{"online": true, "v": 1, "fw": "1.2.0"}` (`fw` optional), retained |
| `BedayaTopics.state` | `bedaya/{deviceId}/state` | `DeviceState`: what the device is, like `{"relay": true}`, retained |
| `BedayaTopics.command` | `bedaya/{deviceId}/command` | `Command`: `{"id", "name", "params"}` |
| `BedayaTopics.commandAck` | `bedaya/{deviceId}/command/ack` | `CommandAck`: `{"id", "ok", "error"?}` |

Read `Telemetry` and `DeviceState` values with the typed getters:
`number('temp')`, `flag('relay')` (a JSON `true`/`false` only, not `1` or
`"true"`) and `text('door')`. Each returns `null` when the value is
missing or of another type. `t['name']` gives the raw value.

### Device state

Telemetry is for readings that change by themselves (temperature,
battery). **State** is what the device *is* until something changes it:
its relay, its mode. A board with a relay reports `relay` there; a board
without one leaves it out.

- **The device is the source of truth.** It reports its whole state with
  `reportState` once after connecting and after every change, including
  one made by a command (before the ack). Each report replaces the last
  one.
- **The controller shows the reported state**, not the command it sent.
  A command says what you *want*; the state says what *is*.
- **It is retained**, so a controller that starts while the device is
  offline still learns the last known state (check `online` to know if
  it is current). While offline, the device queues its state, so the
  broker gets the newest one after the reconnect.
- **Before shutting down on purpose**, a device that changes its state
  while doing so (relay released) reports that state and waits for it,
  then closes. `close()` does not send it for you; see
  [Shutting down](#shutting-down).

```dart
// Controller: a switch that follows the device.
client.device('lamp').state.listen((s) => showSwitch(s.flag('relay')));
await client.device('lamp').send(Command.relay(on: true));
// The switch moves when the lamp reports {"relay": true}, not before.
```

The full contract for firmware is in
[`contract/contract.yaml`](contract/contract.yaml).

### Your own typed topics

```dart
class Reading {
  Reading(this.lux);
  factory Reading.fromJson(Map<String, dynamic> j) => Reading(j['lux'] as num);
  final num lux;
  Map<String, dynamic> toJson() => {'lux': lux};
}

final light = Topic.json(
  '{room}/light',
  fromJson: Reading.fromJson,
  toJson: (r) => r.toJson(),
  qos: Qos.atMostOnce,
);

client.subscribe(light).listen((m) {
  print('${m.params['room']}: ${m.value.lux} lux'); // m.value is a Reading
});
await client.publish(light, Reading(300), params: {'room': 'kitchen'});
```

For payloads that are not JSON, implement `MessageCodec<T>` and use
`Topic(pattern, codec: ...)`.

## Connection state

```dart
client.connectionStates.listen((state) {
  switch (state) {
    case Connected():
      print('online');
    case Reconnecting(:final attempt, :final nextDelay):
      print('retry #$attempt in $nextDelay');
    case Failed(:final error):
      print('gave up: $error');
    case Disconnected() || Connecting():
      break;
  }
});
```

`connectionStates` only sends changes. For the state right now (for
example the first value of a widget), read `client.connectionState`:

```dart
if (client.connectionState is Connected) print('online now');
```

## Reconnect

On by default: about 1s, 2s, 4s, 8s, 16s, then every 30s, ±20%, forever.

```dart
ClientConfig(
  host: 'broker.example.com',
  reconnect: ReconnectPolicy(
    initialDelay: Duration(seconds: 2),
    maxDelay: Duration(minutes: 1),
    maxAttempts: 10, // then Failed; null = forever
  ),
  // Also retry the very first connect (for scripts that start before the
  // network is up). Off by default, so a wrong host fails fast.
  retryFirstConnect: true,
)
```

Use `ReconnectPolicy.never()` to turn it off.

After a few failed attempts the wait reaches `maxDelay`. If the app knows
the network is back (for example from `connectivity_plus`), skip the wait:

```dart
Connectivity().onConnectivityChanged.listen((_) => client.reconnectNow());
```

It runs the attempt the client was waiting for, now, and returns `false`
when there is nothing to do (connected, already connecting,
`Disconnected` or `Failed`; call `connect()` for those two).

Network events often come in a burst: mobile data comes up, then Wi-Fi a
second later, and the attempt started by the first event can fail while
the phone switches networks. So when an attempt started by
`reconnectNow()` fails, the backoff starts over: the next attempt comes
after `initialDelay` (about 1s), then 2s, 4s, …, not after `maxDelay`.
One call per event is enough. The attempts still count toward
`maxAttempts`.

On Android, also call it when the app comes back to the foreground; see
[Background apps lose the network](#background-apps-lose-the-network).

What `await client.connect()` does when the first attempt fails:

| `retryFirstConnect` | `await connect()` |
|---|---|
| `false` (default) | Throws `ConnectionException` at once. |
| `true` | Keeps retrying (`Reconnecting` states) and completes only once connected. With the default policy (no `maxAttempts`) that can take **forever**. After `maxAttempts` failed attempts it throws `ConnectionException` with the last attempt's cause, and the state is `Failed`. |

In both cases, `close()` or `disconnect()` while it waits makes it throw
`ConnectionException`, and the state is `Disconnected`. In an app, don't
block on it: start `connect()` without `await`, catch the error, and show
`connectionStates` (see [Using in Flutter](#using-in-flutter)).

## Shutting down

```dart
await client.close();
```

`close()` disconnects and closes every stream of the client:
`connectionStates`, `errors`, `client.devices`, and every stream from
`subscribe`, `device(...)` and `commands`. Their listeners get `done`, so
an `await for` over one of them ends. The client can't be used after it.
Call it when you are done: at the end of a script, or in a widget's
`dispose`.

`disconnect()` only closes the connection. Streams stay open, the offline
queue keeps its messages, and a later `connect()` brings everything back.
Use it to go offline for a while, for example while the app is in the
background. On Android the network of a background app may go anyway, so
call `connect()` (or `reconnectNow()`) on resume either way; see
[Background apps lose the network](#background-apps-lose-the-network).

In the device role both publish `offline` before closing. A client that
never shuts down cleanly (the app is killed) is reported offline by the
broker through the Last Will.

**A device that changes its state while shutting down** (turns the relay
off, releases a motor) should report the new state first, and wait for
it:

```dart
await me.reportState(DeviceState({'relay': false}));
await client.close();
```

`close()` does **not** wait for messages still on their way, and does not
send the offline queue: a `reportState` that is queued (`PublishResult.queued`,
because the client is reconnecting) stays in the queue (with the default
in-memory queue it is lost with the client), and the broker keeps the old
state. `await reportState(...)` completes with
`PublishResult.sent` once the broker has it. Without the report, the
broker keeps the last state (`{"relay": true}`) next to
`{"online": false}`, and a controller shows an offline device whose relay
looks on. In Flutter, `dispose` can't wait; see
[A device screen](#a-device-screen).

## Delivery guarantees

What `await client.publish(...)` means, and what happens when the network
goes away. `publish` returns a `PublishResult` (`sent`, `queued` or
`dropped`), which you may ignore:

```dart
final result = await me.publish(BedayaTopics.telemetry, reading);
if (result == PublishResult.dropped) log('offline: reading not sent');
```

| | QoS 0, `drop` topics (`BedayaTopics.telemetry`) | QoS 1, `queue` topics (default for `Topic.json`, acks) |
|---|---|---|
| Connected | `sent` once sent. | `sent` when the **broker confirms** it (PUBACK). |
| Offline | `dropped`: a reading replayed later would look current. | `queued`: sent after the reconnect. |
| Connection drops before the broker confirms | May be lost. | Goes back into the offline queue and is **sent again** after the reconnect. |
| Arrives | At most once. | **At least once** while it stays in the queue: possibly twice. |

Commands are different: `send()` never queues them (see
[Offline queue](#offline-queue)). Before a command goes out, `send()`
waits until the broker has confirmed the subscription to its ack topic
(SUBACK), on the current connection, so a fast ack is never missed. That
subscription is made on the first command to a device and kept until the
client is closed, so later commands don't wait for it. If the broker
refuses it, `send()` throws `SubscriptionException` and sends nothing.

- **"At least once" has limits.** A queued message is sent again until
  the broker confirms it, as long as it is still in the queue and the
  connection comes back. It is lost if the queue is full (the oldest
  message goes, reported on `client.errors`), if it is older than
  `queueTtl`, or if the app stops (the default queue lives in memory;
  implement `MessageQueue` to keep it on disk).
- **Dead links are noticed.** If the network vanishes without closing the
  connection (lost WiFi, WiFi → 4G), a ping with no answer ends the
  connection after about 2 × `keepAlive`, and the client reconnects.
  Lower `keepAlive` to notice sooner, at the cost of more traffic.
- **Order is kept.** Queued messages are sent oldest first, and new ones
  on `queue` topics wait behind them until the queue is empty.
- **Duplicates are possible with QoS 1.** A message whose ack was lost is
  sent again. For commands, compare `Command.id` if running one twice
  would be a problem.
- **A `CommandTimeoutException` means the outcome is unknown**, not that
  nothing happened: the command may have reached the device and only the
  confirmation or the ack was late. It is never sent again after the
  timeout. Prefer commands that set a state (`Command.relay(on: true)`)
  over ones that flip it.
- **Receivers miss what is sent while they are offline.** Sessions are
  clean: the queue covers the *sender's* offline time, not the
  receiver's. A device's retained `status` is always delivered on
  subscribe.

## Offline queue

While not connected, what `publish` does depends on the topic's
`OfflinePolicy`:

| Policy | While offline | Used by |
|---|---|---|
| `queue` (default) | Kept (`PublishResult.queued`), and sent in order after the next connect (after resubscribing), waiting for the broker's confirmation of each QoS 1 or 2 message | `commandAck`, `state`, your own topics |
| `drop` | Thrown away; `publish` returns `PublishResult.dropped` | `telemetry`, `status` |
| `fail` | `publish` throws `ConnectionException` | `command`, but `device.send()` doesn't throw at once: it waits for the connection within its timeout (below) |

Telemetry is dropped because a reading replayed after a reconnect looks
current. Commands are never queued: `device.send()` waits for the
connection only until its timeout (10s by default, then
`CommandTimeoutException`), and a command that timed out is **never**
sent later. While it waits, the command seems to hang, and nothing tells
the user that it waits for the connection, not for the device. In an app,
disable command buttons while not `Connected` (see
[Command buttons](#command-buttons)). The wait is traced at `info`
(`offline: ... waits up to ... for the connection`). Pick a policy for your own topics:

```dart
final alarm = Topic.json(
  '{deviceId}/alarm',
  fromJson: Alarm.fromJson,
  toJson: (a) => a.toJson(),
  offline: OfflinePolicy.queue, // an alarm should arrive, even late
);
```

The queue itself:

```dart
ClientConfig(
  host: 'broker.example.com',
  maxQueueSize: 500,              // drop the oldest when full; 0 = no queue
  queueTtl: Duration(minutes: 10), // drop messages older than this
)
```

What is reported when a message is thrown away:

| Why | Reported |
|---|---|
| The queue is full (the oldest message goes) | On `client.errors`, as a `MessageDroppedException` |
| Older than `queueTtl` | Not reported; it is skipped when the queue is sent |
| An `OfflinePolicy.drop` topic while offline | `publish` returns `PublishResult.dropped`; not reported on `client.errors` |

The default queue lives in memory. To keep
messages across app restarts, implement `MessageQueue` and pass it as
`BedayaClient(config, queue: myQueue)`.

## Security

On a broker without logins, anyone who can reach it can read your devices
and **send them commands**: a command is just a message on
`{prefix}/{deviceId}/command`, and the prefix and ids are easy to guess or
to read from your app. The public broker in the Quick start is for trying
things out only.

For real devices:

- **Use your own broker with logins.** Every client sends a username and
  password:

  ```dart
  ClientConfig(
    host: 'mqtt.example.com',
    useTls: true, // without TLS the password crosses the network in clear
    username: 'living-room-fan',
    password: fanPassword, // never hard-coded in an app you ship
  )
  ```

- **Limit each login to its own topics** with the broker's access control.
  A refused subscription is reported on `client.errors` only if the
  broker answers with a failure code; Mosquitto doesn't (see Common
  mistakes).
  With Mosquitto, an `acl_file` like this lets each device (logged in with
  its device id as username) use only its own topics, and the app use all
  of them (shown with the default prefix, `bedaya`):

  ```text
  pattern readwrite bedaya/%u/#

  user app
  topic readwrite bedaya/#
  ```

- **Use TLS** (next section), so logins and payloads can't be read or
  changed on the way.
- **Check commands on the device.** It should ignore names and params it
  doesn't expect, and a `Command.id` it has already handled.

## TLS

```dart
ClientConfig(
  host: 'broker.example.com',
  useTls: true, // port 8883 by default
  // Only for a self-signed or private broker certificate:
  caCertificate: await File('ca.crt').readAsString(),
  // Only if the broker checks client certificates (mutual TLS):
  clientCertificate: await File('client.crt').readAsString(),
  clientKey: await File('client.key').readAsString(),
)
```

Certificates are PEM text, so they can also come from Flutter assets.

## Web

In the browser the client always uses MQTT over WebSocket. Point it at the
broker's WebSocket port:

```dart
ClientConfig(
  host: 'broker.hivemq.com',
  port: 8884, // HiveMQ's secure WebSocket port
  useTls: true,
  webSocketPath: '/mqtt', // the default
)
```

The browser checks the certificate itself, so custom certificates are not
supported on the web. On native platforms, set `useWebSocket: true` to use
WebSocket instead of TCP.

## Using in Flutter

### Platform setup

The app needs network access, or it can't reach the broker:

- **Android**: add the permission to `android/app/src/main/AndroidManifest.xml`:

  ```xml
  <uses-permission android:name="android.permission.INTERNET"/>
  ```

  Debug builds work without it (Flutter adds it to the debug manifest
  only), so a missing permission shows up only in the **release** build.
- **macOS**: add this to both `macos/Runner/DebugProfile.entitlements` and
  `macos/Runner/Release.entitlements`:

  ```xml
  <key>com.apple.security.network.client</key>
  <true/>
  ```

- **Web**: use the broker's WebSocket port, see [Web](#web).

### A screen with a client

```dart
import 'dart:async';

import 'package:bedaya_mqtt/bedaya_mqtt.dart';
import 'package:flutter/material.dart';

class FanScreen extends StatefulWidget {
  const FanScreen({super.key, required this.client});

  /// Passed in, so a test can give the screen a client on a MemoryBroker.
  final BedayaClient client;

  @override
  State<FanScreen> createState() => _FanScreenState();
}

class _FanScreenState extends State<FanScreen> {
  BedayaClient get client => widget.client;

  // Made once, not in build(): a new stream on every build would
  // subscribe again each time, and could miss messages.
  late final Stream<Telemetry> telemetry = client
      .device('living-room-fan')
      .on(BedayaTopics.telemetry);

  StreamSubscription<MqttConnectionState>? _states;
  late MqttConnectionState _state;
  String? _error;

  @override
  void initState() {
    super.initState();
    _state = client.connectionState;
    _states = client.connectionStates.listen((s) => setState(() => _state = s));
    // Not awaited: with retryFirstConnect it may wait a long time.
    client.connect().catchError((Object e) {
      if (mounted) setState(() => _error = '$e');
    });
  }

  @override
  void dispose() {
    _states?.cancel();
    client.close();
    super.dispose();
  }

  @override
  Widget build(BuildContext context) {
    return Column(
      children: [
        Text(_error ?? (_state is Connected ? 'connected' : 'not connected')),
        StreamBuilder(
          stream: telemetry,
          builder: (context, snap) =>
              Text('temp: ${snap.data?.number('temp') ?? '-'}'),
        ),
      ],
    );
  }
}
```

The screen owns the client it gets: it closes it in `dispose`. Create the
client once (in `main`, or in the state of the widget that opens this
screen), not in a `build` method.

### Background apps lose the network

On Android, an app in the background can lose the network **while the
phone is online**: Android blocks the network of background apps (on some
phones after about half a minute). The connection drops, every reconnect
fails with `Failed host lookup`, and the broker publishes the Last Will,
so a device app shows as offline. When the app comes back to the
foreground, no network event comes (the phone's network never changed),
so the client waits for its next scheduled attempt, up to `maxDelay`.

Try at once on resume, next to the network events:

```dart
late final AppLifecycleListener _lifecycle;
StreamSubscription<List<ConnectivityResult>>? _network;

@override
void initState() {
  super.initState();
  _lifecycle = AppLifecycleListener(onResume: client.reconnectNow);
  _network = Connectivity().onConnectivityChanged.listen(
    (_) => client.reconnectNow(),
  );
  // ...
}

@override
void dispose() {
  _lifecycle.dispose();
  _network?.cancel();
  // ...
}
```

`reconnectNow()` does nothing when there is nothing to retry, so calling
it too often is fine. If the app called `disconnect()` when it went to the
background, call `connect()` on resume instead.

### Command buttons

`device.send()` while the client is reconnecting doesn't fail at once: it
waits for the connection, up to its timeout. To the user the button looks
stuck. Disable command buttons (or show "waiting for connection") while
not `Connected`:

```dart
FilledButton(
  onPressed: _state is Connected
      ? () => client.device('lamp').send(Command.relay(on: true))
      : null,
  child: const Text('Turn on'),
)
```

### A device screen

A screen in the device role that changes its state when it closes (turns
the torch off) should report that state before closing the client.
`dispose` can't wait, so start a helper without awaiting it; the helper
awaits each step:

```dart
@override
void dispose() {
  unawaited(_shutDown()); // dispose can't wait; _shutDown does
  super.dispose();
}

Future<void> _shutDown() async {
  await torch.off();
  try {
    // Wait for the broker, but not forever on a dead link.
    await me
        .reportState(DeviceState({'relay': false}))
        .timeout(const Duration(seconds: 2));
  } on TimeoutException {
    // The broker keeps the old state; `online: false` still says it is old.
  }
  await client.close();
}
```

### Widget tests

`testWidgets` runs on a fake clock. With the in-memory broker from
[Testing your code](#testing-your-code), this is what works:

- `await` client calls (`connect`, `publish`, `send`, `close`) directly.
- After something that should show up in a widget, or a retained message
  the broker delivers, call `await tester.pump(Duration.zero)`. A plain
  `tester.pump()` runs no timers, and the new value may only show one frame
  later.
- Close every client at the end. A client that is reconnecting (after
  `transport.drop()` or `broker.stop()`) has a timer waiting, and the test
  fails with "A Timer is still pending".

```dart
import 'package:bedaya_mqtt/bedaya_mqtt.dart';
import 'package:bedaya_mqtt/testing.dart';
import 'package:flutter/material.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  testWidgets('shows the fan temperature', (tester) async {
    final broker = MemoryBroker();

    // The other side: a fake fan on the same in-memory broker.
    final fanClient = BedayaClient(
      ClientConfig(host: 'memory'),
      transport: MemoryTransport(broker),
    );
    final fan = fanClient.asDevice('living-room-fan');
    await fanClient.connect();

    // The screen gets its client from the test.
    final client = BedayaClient(
      ClientConfig(host: 'memory'),
      transport: MemoryTransport(broker),
    );
    await tester.pumpWidget(MaterialApp(home: FanScreen(client: client)));
    await tester.pump(Duration.zero); // the screen's connect() finishes
    expect(find.text('connected'), findsOneWidget);

    await fan.publish(BedayaTopics.telemetry, Telemetry({'temp': 24.5}));
    await tester.pump(Duration.zero); // the message reaches the widget
    expect(find.text('temp: 24.5'), findsOneWidget);

    await tester.pumpWidget(const SizedBox()); // dispose() closes `client`
    await fanClient.close();
  });
}
```

## All devices at once

```dart
client.devices.changes.listen((all) {
  for (final d in all.values) {
    print('${d.id}: ${d.online ? 'online' : 'offline'}, last seen ${d.lastSeen}');
  }
});
```

`client.devices.devices` is the same map right now, and
`client.devices['a1']` one device. The registry listens to the status,
state, telemetry and command ack topics of every device, and keeps this
per device:

- `online`: from the status topic. Any live state, telemetry or ack also
  counts as online.
- `lastSeen`: when the last **live** message arrived. `null` means the
  only thing known is the retained status the broker kept, which may be
  days old.
- `lastTelemetry`: the last telemetry it sent, so a device list can show
  each battery from `changes` alone:
  `d.lastTelemetry?.number('battery')`. `null` until one arrives.
  Telemetry is not retained, so a device that is offline has none.
- `state`: what it last reported it is (`d.state?.flag('relay')`).
  Retained, so it is known right after connecting, also for an offline
  device. See [Device state](#device-state).
- `contractVersion` and `firmwareVersion`: from its status (`v` and
  `fw`), so also known for an offline device. Show "update available" when
  `firmwareVersion` is old, and handle a device whose `contractVersion`
  isn't `BedayaTopics.contractVersion`.

**The broker remembers every device id.** The status is retained, so
every id that ever connected shows up here as an offline device, even one
you renamed long ago. To remove one:

```dart
await client.forgetDevice('old-device-id');
```

It clears the retained status and state (empty retained messages). Every running
registry drops the device, and clients that start later don't see it. A
device that is still running comes back with its next message. It needs a
connection: it is never queued, because sent late it could erase the
status of a device that came back meanwhile.

## Tracing and debugging

Pass a `logger` to see every step the client takes. `print` works:

```dart
BedayaClient(ClientConfig(host: 'broker.hivemq.com', logger: print));
```

```text
12:00:01.204 [info] connecting to broker.hivemq.com
12:00:01.391 [info] connected
12:00:01.392 [debug] subscribe bedaya/+/telemetry (atMostOnce)
12:00:03.410 [debug] received bedaya/a1/telemetry {"temp":24.5}
12:00:09.001 [warning] connection lost
12:00:09.002 [info] reconnect #1 in 0:00:01.000000
```

Each `BedayaLogRecord` has a `level` (`debug`, `info`, `warning`, `error`),
a `message`, the `error` behind it, and a `time`, so you can filter or send
records to your own logging. Off by default.

To understand the code itself, [doc/ARCHITECTURE.md](doc/ARCHITECTURE.md)
follows each operation (connect, publish, receive, reconnect, commands)
through the files, and lists where to look for common problems.

## Errors

| Where | What |
|---|---|
| `connect()` | `ConnectionException`: broker unreachable, silent (`did not answer CONNECT within 5s`), or refused (for example `notAuthorized`), or `close()`/`disconnect()` was called before it finished. With `retryFirstConnect`, an unreachable broker throws only after `maxAttempts` (see [Reconnect](#reconnect)) |
| `publish()` | `ConnectionException` while offline, for a topic with `OfflinePolicy.fail` or with the queue turned off (`maxQueueSize: 0`). `PublishDeadlineException` when a `deadline` passes. `ArgumentError` for a missing or invalid param |
| `forgetDevice()` | `ConnectionException` when not connected. `StateError` for the client's own device id |
| `send()` | `CommandTimeoutException` when the command could not be sent, or no ack arrived, within its timeout (10s by default). The outcome is then unknown, see [Delivery guarantees](#delivery-guarantees). `SubscriptionException` when the broker refuses the ack subscription; the command was then not sent |
| `client.errors` | `DecodeException` for payloads that don't decode, `MessageDroppedException` when the queue is full, `SubscriptionException` when the broker refuses a subscription (with the filter, the reason, and whether it was the first connect, a reconnect or a new listener) |

Every exception from the package extends `BedayaException`, except
`ArgumentError`, which means a mistake in the calling code.

## Testing your code

`package:bedaya_mqtt/testing.dart` has an in-memory broker that supports
wildcards, retained messages and the Last Will:

```dart
import 'package:bedaya_mqtt/bedaya_mqtt.dart';
import 'package:bedaya_mqtt/testing.dart';

final broker = MemoryBroker();
final deviceTransport = MemoryTransport(broker);
final device = BedayaClient(
  ClientConfig(host: 'memory'),
  transport: deviceTransport,
);
final controller = BedayaClient(
  ClientConfig(host: 'memory'),
  transport: MemoryTransport(broker),
);

// Later, in a test:
deviceTransport.drop(); // the device loses its network (Last Will sent)
broker.stop();          // the broker goes down for everyone
broker.start();
```

For Flutter widget tests (`testWidgets`), see
[Widget tests](#widget-tests).

## Good to know

- Every stream gets each message once, even when filters overlap (for
  example `client.devices`, which listens to `bedaya/+/state`, and
  `client.device('lamp').state`). The client never sends the broker
  overlapping subscriptions, because some brokers (Mosquitto) would send
  a copy per subscription. A stream that starts later still gets the
  retained message, from the client's own memory. One side effect: a
  `SubscriptionException` may name the wider filter, since that is what
  the broker was asked for.
- The offline queue lives in memory: it is lost if the app stops. To keep
  it across restarts, implement `MessageQueue` (see above).
- **Using an AI coding assistant?** Point it to
  [`llms.txt`](https://github.com/bedaya-dev/bedaya_mqtt/blob/main/llms.txt):
  the whole API on one page, with the rules that are easy to get wrong.
  It also ships in the package, so the assistant can read it from your
  pub cache.

See also [Common mistakes](#common-mistakes) and
[Delivery guarantees](#delivery-guarantees).

## About Bedaya

Bedaya is building a Flutter app for controlling ESP devices over MQTT. This
package is the free, open source part, and it works with any MQTT broker and
any devices that follow the [contract](contract/contract.yaml).

## License

BSD 3-Clause. See [LICENSE](LICENSE).
