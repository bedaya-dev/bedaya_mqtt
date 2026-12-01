// The client under a fake clock, the way Flutter's `testWidgets` runs it.
//
// Regression: `close()` never completed under `fakeAsync`. It awaited
// `StreamSubscription.cancel()`, which (with nothing to clean up) returns a
// future the SDK made in the root zone; its `await` resumes through the
// root zone's microtasks, which a fake clock never runs.
import 'dart:async';
import 'dart:convert';

import 'package:bedaya_mqtt/bedaya_mqtt.dart';
import 'package:bedaya_mqtt/testing.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

/// Moves the fake clock until [future] is done, like a widget test that
/// pumps. Fails if it takes more than [limit] of fake time.
T pumpUntilDone<T>(
  FakeAsync async,
  Future<T> future, {
  Duration limit = const Duration(seconds: 10),
}) {
  var done = false;
  late T value;
  Object? error;
  future.then(
    (v) {
      value = v;
      done = true;
    },
    onError: (Object e) {
      error = e;
      done = true;
    },
  );
  final end = async.elapsed + limit;
  while (!done && async.elapsed < end) {
    async.elapse(const Duration(milliseconds: 100));
  }
  if (!done) fail('not done after $limit of fake time');
  if (error != null) throw error!;
  return value;
}

void main() {
  test('connect() and close() complete on a bare client', () {
    fakeAsync((async) {
      final transport = MemoryTransport(MemoryBroker());
      final client = BedayaClient(
        ClientConfig(host: 'memory'),
        transport: transport,
      );

      pumpUntilDone(async, client.connect());
      print('after connect: ${client.connectionState}');
      expect(client.connectionState, isA<Connected>());

      pumpUntilDone(async, client.close());
      print('after close: ${client.connectionState}, at ${async.elapsed}');
      expect(client.connectionState, isA<Disconnected>());
      expect(transport.state, TransportState.disconnected);
      expect(async.pendingTimers, isEmpty);
    });
  });

  test('close() completes in the device role and sends "offline"', () {
    fakeAsync((async) {
      final broker = MemoryBroker();
      final client = BedayaClient(
        ClientConfig(host: 'memory'),
        transport: MemoryTransport(broker),
      );
      client.asDevice('a1');

      pumpUntilDone(async, client.connect());
      pumpUntilDone(async, client.close());

      final status = utf8.decode(broker.retained['bedaya/a1/status']!.payload);
      print('retained status after close: $status');
      expect(status, '{"online":false,"v":1}');
      expect(async.pendingTimers, isEmpty);
    });
  });

  test('close() completes with a logger, the registry and an ack listener', () {
    fakeAsync((async) {
      final broker = MemoryBroker();
      final lines = <String>[];
      final controller = BedayaClient(
        ClientConfig(host: 'memory', logger: (r) => lines.add('$r')),
        transport: MemoryTransport(broker),
      );
      final device = BedayaClient(
        ClientConfig(host: 'memory'),
        transport: MemoryTransport(broker),
      );
      final me = device.asDevice('a1');
      me.commands.listen(me.ack);

      pumpUntilDone(async, device.connect());
      pumpUntilDone(async, controller.connect());

      // Every internal subscription close() has to cancel: the trace
      // listener (logger), the registry, and send()'s ack listener.
      controller.devices.changes.listen((_) {});
      final ack = pumpUntilDone(
        async,
        controller.device('a1').send(Command.relay(on: true)),
      );
      print('ack: ok=${ack.ok}, devices: ${controller.devices.devices.keys}');
      expect(ack.ok, isTrue);

      pumpUntilDone(async, controller.close());
      pumpUntilDone(async, device.close());
      print('controller trace ends with: ${lines.last}');
      expect(broker.clientCount, 0);
      expect(async.pendingTimers, isEmpty);
    });
  });

  test('cancelling a stream unsubscribes, and its cancel() completes', () {
    fakeAsync((async) {
      final transport = MemoryTransport(MemoryBroker());
      final client = BedayaClient(
        ClientConfig(host: 'memory'),
        transport: transport,
      );
      pumpUntilDone(async, client.connect());

      final sub = client.subscribe(BedayaTopics.telemetry).listen((_) {});
      async.flushMicrotasks();
      print('subscribed: ${transport.subscriptions.keys}');
      expect(transport.subscriptions.keys, ['bedaya/+/telemetry']);

      pumpUntilDone(async, sub.cancel());
      print('after cancel: ${transport.subscriptions.keys}');
      expect(transport.subscriptions, isEmpty);

      pumpUntilDone(async, client.close());
    });
  });

  test('close() during a retrying first connect makes connect() throw', () {
    fakeAsync((async) {
      final broker = MemoryBroker()..stop();
      final client = BedayaClient(
        ClientConfig(host: 'memory', retryFirstConnect: true),
        transport: MemoryTransport(broker),
      );

      Object? error;
      unawaited(
        client.connect().then((_) {}, onError: (Object e) => error = e),
      );
      async.elapse(const Duration(seconds: 3));
      print('while waiting: ${client.connectionState}');
      expect(client.connectionState, isA<Reconnecting>());

      pumpUntilDone(async, client.close());
      async.flushMicrotasks();
      print('connect() threw: $error');
      expect(error, isA<ConnectionException>());
      expect(client.connectionState, isA<Disconnected>());
      expect(async.pendingTimers, isEmpty);
    });
  });

  test('close() ends a subscribe stream under a fake clock', () {
    fakeAsync((async) {
      final client = BedayaClient(
        ClientConfig(host: 'memory'),
        transport: MemoryTransport(MemoryBroker()),
      );
      var ended = false;
      client
          .subscribe(BedayaTopics.telemetry)
          .listen((_) {}, onDone: () => ended = true);
      pumpUntilDone(async, client.connect());
      pumpUntilDone(async, client.close());
      async.flushMicrotasks();
      print('stream ended: $ended');
      expect(ended, isTrue);
      expect(async.pendingTimers, isEmpty);
    });
  });
}
