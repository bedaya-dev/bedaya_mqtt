import 'dart:async';

import 'package:bedaya_mqtt/bedaya_mqtt.dart';
import 'package:bedaya_mqtt/testing.dart';
import 'package:test/test.dart';

/// A topic that uses the offline queue (the default for Topic.json).
final reading = Topic.json(
  '{deviceId}/reading',
  fromJson: Telemetry.fromJson,
  toJson: (t) => t.toJson(),
);

/// Holds publish until [gate] completes, to drop the connection while a
/// QoS 1 message waits for its PUBACK.
class SlowTransport implements MqttTransport {
  SlowTransport(this.inner);
  final MemoryTransport inner;
  Completer<void>? gate;

  @override
  TransportState get state => inner.state;
  @override
  Stream<TransportState> get states => inner.states;
  @override
  Stream<RawMessage> get messages => inner.messages;
  @override
  Future<void> connect({RawMessage? lastWill}) =>
      inner.connect(lastWill: lastWill);
  @override
  Future<void> disconnect() => inner.disconnect();
  @override
  Future<void> subscribe(String filter, Qos qos) =>
      inner.subscribe(filter, qos);
  @override
  Future<void> unsubscribe(String filter) => inner.unsubscribe(filter);
  @override
  Future<void> publish(RawMessage message) async {
    final g = gate;
    if (g != null) {
      await g.future;
      throw const ConnectionException('Connection lost before PUBACK');
    }
    await inner.publish(message);
  }
}

void main() {
  const params = {'deviceId': 'a1'};
  late MemoryBroker broker;
  late BedayaClient client;

  setUp(() {
    broker = MemoryBroker();
    client = BedayaClient(
      const ClientConfig(host: 'memory', reconnect: ReconnectPolicy.never()),
      transport: MemoryTransport(broker),
    );
  });
  tearDown(() => client.close());

  test('connected: sent', () async {
    await client.connect();
    final results = [
      await client.publish(
        BedayaTopics.telemetry,
        const Telemetry({'t': 1}),
        params: params,
      ),
      await client.publish(reading, const Telemetry({'t': 1}), params: params),
    ];
    print('  telemetry (QoS 0), reading (QoS 1): $results');
    expect(results, [PublishResult.sent, PublishResult.sent]);
  });

  test('offline: queued for a queue topic, dropped for a drop topic', () async {
    final queued = await client.publish(
      reading,
      const Telemetry({'t': 1}),
      params: params,
    );
    final dropped = await client.publish(
      BedayaTopics.telemetry,
      const Telemetry({'t': 1}),
      params: params,
    );
    print('  reading: $queued, telemetry: $dropped');
    expect(queued, PublishResult.queued);
    expect(dropped, PublishResult.dropped);
    expect(client.queuedMessages, 1);
  });

  test('connected but behind older queued messages: queued', () async {
    final slow = SlowTransport(MemoryTransport(broker));
    final c = BedayaClient(
      const ClientConfig(host: 'memory', reconnect: ReconnectPolicy.never()),
      transport: slow,
    );
    await c.publish(reading, const Telemetry({'t': 1}), params: params);
    slow.gate = Completer<void>(); // the drain hangs on the first message
    unawaited(c.connect().catchError((Object _) {}));
    await c.connectionStates.firstWhere((s) => s is Connected);

    final behind = await c.publish(
      reading,
      const Telemetry({'t': 2}),
      params: params,
    );
    print('  while the queue is being sent: $behind');
    expect(behind, PublishResult.queued);
    slow.gate!.complete();
    await c.close();
  });

  test('the connection drops before PUBACK: queued again', () async {
    final slow = SlowTransport(MemoryTransport(broker));
    final c = BedayaClient(
      const ClientConfig(host: 'memory', reconnect: ReconnectPolicy.never()),
      transport: slow,
    );
    await c.connect();
    slow.gate = Completer<void>();
    final pending = c.publish(
      reading,
      const Telemetry({'t': 1}),
      params: params,
    );
    slow.gate!.complete();
    final result = await pending;
    print('  not confirmed: $result, queue: ${c.queuedMessages}');
    expect(result, PublishResult.queued);
    expect(c.queuedMessages, 1);
    await c.close();
  });

  test('with a deadline: sent, once connected', () async {
    final pending = client.publish(
      reading,
      const Telemetry({'t': 1}),
      params: params,
      deadline: DateTime.now().add(const Duration(seconds: 2)),
    );
    await client.connect();
    expect(await pending, PublishResult.sent);
  });

  test('the device role returns it too: publish, reportState, ack', () async {
    final me = client.asDevice('a1');
    final offline = await me.reportState(const DeviceState({'relay': true}));
    await client.connect();
    final online = await me.reportState(const DeviceState({'relay': false}));
    final acked = await me.ack(Command.relay(on: false));
    print('  offline: $offline, online: $online, ack: $acked');
    expect(offline, PublishResult.queued);
    expect(online, PublishResult.sent);
    expect(acked, PublishResult.sent);
  });
}
