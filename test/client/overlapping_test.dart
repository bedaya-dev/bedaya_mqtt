// Overlapping filters (the registry's `bedaya/+/state` and one device's
// `bedaya/lamp/state`) must give every stream each message once.
//
// Some brokers (Mosquitto) send a live message once per matching
// subscription, and every broker sends retained messages again on each
// subscribe. So the client never sends the broker overlapping
// subscriptions: a covered filter rides on the wider one, and gets the
// retained messages from the client's own cache.
import 'package:bedaya_mqtt/bedaya_mqtt.dart';
import 'package:bedaya_mqtt/testing.dart';
import 'package:test/test.dart';

void main() {
  late MemoryBroker broker;
  late MemoryTransport transport;
  late BedayaClient client;
  late BedayaClient lampClient;
  late DeviceEndpoint lamp;

  setUp(() async {
    broker = MemoryBroker();
    transport = MemoryTransport(broker);
    client = BedayaClient(
      const ClientConfig(host: 'memory'),
      transport: transport,
    );
    lampClient = BedayaClient(
      const ClientConfig(host: 'memory'),
      transport: MemoryTransport(broker),
    );
    lamp = lampClient.asDevice('lamp');
    await lampClient.connect();
    await lamp.reportState(const DeviceState({'relay': true}));
  });

  tearDown(() async {
    await client.close();
    await lampClient.close();
  });

  String relays(List<DeviceState> states) =>
      states.map((s) => s.flag('relay')).join(',');

  test('a covered filter is not subscribed at the broker', () async {
    client.devices; // +/status, +/state, +/telemetry, +/command/ack
    client.device('lamp').state.listen((_) {});
    await client.connect();
    await pumpEventQueue();
    print('  broker subscriptions: ${transport.subscriptions.keys}');
    expect(transport.subscriptions.keys, isNot(contains('bedaya/lamp/state')));
    expect(transport.subscriptions.keys, contains('bedaya/+/state'));
  });

  test('a stream that starts after a covering one gets the retained '
      'message once, from the cache', () async {
    final registry = client.devices;
    await client.connect();
    await pumpEventQueue();
    expect(registry['lamp']?.state, isNotNull);

    final got = <DeviceState>[];
    client.device('lamp').state.listen(got.add);
    await pumpEventQueue();
    print('  late stream got: ${relays(got)}');
    expect(relays(got), 'true');
  });

  test(
    'a second stream on the same filter gets the retained message too',
    () async {
      final first = <DeviceState>[];
      final second = <DeviceState>[];
      client.device('lamp').state.listen(first.add);
      await client.connect();
      await pumpEventQueue();
      client.device('lamp').state.listen(second.add);
      await pumpEventQueue();
      print('  first: ${relays(first)}, second: ${relays(second)}');
      expect(relays(first), 'true');
      expect(relays(second), 'true');
    },
  );

  test('swapping subscriptions: no copies, no gap', () async {
    final got = <DeviceState>[];
    client.device('lamp').state.listen(got.add);
    await client.connect();
    await pumpEventQueue();
    expect(transport.subscriptions.keys, ['bedaya/lamp/state']);

    // A wider filter takes over: the broker sends the retained state again
    // (for `+/state`); the lamp stream must not see it twice.
    final wide = client.subscribe(BedayaTopics.state).listen((_) {});
    await pumpEventQueue();
    expect(transport.subscriptions.keys, ['bedaya/+/state']);
    await lamp.reportState(const DeviceState({'relay': false}));
    await pumpEventQueue();

    // And back: `lamp/state` is subscribed again (retained sent again).
    await wide.cancel();
    await pumpEventQueue();
    expect(transport.subscriptions.keys, ['bedaya/lamp/state']);
    await lamp.reportState(const DeviceState({'relay': true}));
    await pumpEventQueue();

    print('  lamp stream: ${relays(got)}');
    expect(relays(got), 'true,false,true');
  });

  test(
    'a refused wide filter: the narrow ones are subscribed on their own',
    () async {
      broker.rejectSubscription = (filter) => filter == 'bedaya/+/state';
      final errors = <BedayaException>[];
      client.errors.listen(errors.add);
      final got = <DeviceState>[];
      client.subscribe(BedayaTopics.state).listen((_) {});
      client.device('lamp').state.listen(got.add);
      await client.connect();
      await pumpEventQueue();
      print('  broker subscriptions: ${transport.subscriptions.keys}');
      print('  errors: $errors');
      expect(transport.subscriptions.keys, ['bedaya/lamp/state']);
      expect(
        errors.whereType<SubscriptionException>().single.filter,
        'bedaya/+/state',
      );
      expect(relays(got), 'true');
    },
  );

  test('send() works when the registry covers the ack filter', () async {
    lamp.commands.listen(lamp.ack);
    client.devices;
    await client.connect();
    final ack = await client
        .device('lamp')
        .send(Command.relay(on: false))
        .timeout(const Duration(seconds: 2));
    print('  broker subscriptions: ${transport.subscriptions.keys}');
    expect(ack.ok, isTrue);
    expect(
      transport.subscriptions.keys,
      isNot(contains('bedaya/lamp/command/ack')),
    );
  });

  test('a cleared retained message is not replayed from the cache', () async {
    client.devices;
    await client.connect();
    await pumpEventQueue();
    await client.forgetDevice('lamp');
    await pumpEventQueue();

    final got = <DeviceState>[];
    client.device('lamp').state.listen(got.add);
    await pumpEventQueue();
    expect(got, isEmpty);
    expect(broker.retained.keys, isNot(contains('bedaya/lamp/state')));
  });
}
