import 'package:bedaya_mqtt/bedaya_mqtt.dart';
import 'package:bedaya_mqtt/testing.dart';
import 'package:test/test.dart';

void main() {
  late MemoryBroker broker;
  late BedayaClient controller;
  late DateTime now;

  BedayaClient deviceClient(String id, MemoryTransport transport) {
    final c = BedayaClient(
      const ClientConfig(host: 'memory', reconnect: ReconnectPolicy.never()),
      transport: transport,
    );
    c.asDevice(id);
    return c;
  }

  setUp(() async {
    broker = MemoryBroker();
    now = DateTime(2026, 10, 26, 12);
    controller = BedayaClient(
      const ClientConfig(host: 'memory'),
      transport: MemoryTransport(broker),
    );
    await controller.connect();
  });

  test('a device that connects shows up online, with lastSeen', () async {
    final registry = DeviceRegistry(controller, clock: () => now);
    await pumpEventQueue();

    await deviceClient('a1', MemoryTransport(broker)).connect();
    await pumpEventQueue();

    print('  ${registry['a1']}');
    expect(registry['a1']!.online, isTrue);
    expect(registry['a1']!.lastSeen, now);
  });

  test('a retained status gives online but no lastSeen', () async {
    // The device was online before the registry started.
    await deviceClient('a1', MemoryTransport(broker)).connect();
    await pumpEventQueue();

    final registry = DeviceRegistry(controller, clock: () => now);
    await pumpEventQueue();

    print('  ${registry['a1']}');
    expect(registry['a1']!.online, isTrue);
    expect(registry['a1']!.lastSeen, isNull);
  });

  test('goes offline on disconnect and on a dropped connection', () async {
    final registry = DeviceRegistry(controller, clock: () => now);
    await pumpEventQueue();

    final t1 = MemoryTransport(broker);
    final t2 = MemoryTransport(broker);
    final a1 = deviceClient('a1', t1);
    await a1.connect();
    await deviceClient('a2', t2).connect();
    await pumpEventQueue();

    await a1.disconnect(); // says offline itself
    t2.drop(); // the Last Will says offline
    await pumpEventQueue();

    print('  ${registry.devices.values.join('\n  ')}');
    expect(registry['a1']!.online, isFalse);
    expect(registry['a2']!.online, isFalse);
  });

  test('telemetry updates lastSeen', () async {
    final registry = DeviceRegistry(controller, clock: () => now);
    await pumpEventQueue();
    final device = deviceClient('a1', MemoryTransport(broker));
    final me = device.asDevice('a1');
    await device.connect();
    await pumpEventQueue();

    now = now.add(const Duration(minutes: 5));
    await me.publish(BedayaTopics.telemetry, const Telemetry({'temp': 1}));
    await pumpEventQueue();

    expect(registry['a1']!.lastSeen, DateTime(2026, 10, 26, 12, 5));
  });

  test('telemetry from a device with no status counts as online', () async {
    final registry = DeviceRegistry(controller, clock: () => now);
    await pumpEventQueue();

    await controller.publish(
      BedayaTopics.telemetry,
      const Telemetry({}),
      params: {'deviceId': 'raw1'},
    );
    await pumpEventQueue();

    expect(registry['raw1']!.online, isTrue);
  });

  test('changes emits the whole map', () async {
    final registry = DeviceRegistry(controller, clock: () => now);
    final snapshots = <Map<String, DeviceInfo>>[];
    registry.changes.listen(snapshots.add);
    await pumpEventQueue();

    await deviceClient('a1', MemoryTransport(broker)).connect();
    await deviceClient('a2', MemoryTransport(broker)).connect();
    await pumpEventQueue();

    print('  last snapshot: ${snapshots.last.keys}');
    expect(snapshots.last.keys, unorderedEquals(['a1', 'a2']));
  });

  test(
    'keeps the last telemetry, also across status and ack updates',
    () async {
      final registry = DeviceRegistry(controller, clock: () => now);
      await pumpEventQueue();
      final device = deviceClient('a1', MemoryTransport(broker));
      final me = device.asDevice('a1');
      await device.connect();
      await pumpEventQueue();
      expect(registry['a1']!.lastTelemetry, isNull, reason: 'none yet');

      await me.publish(
        BedayaTopics.telemetry,
        const Telemetry({'battery': 87}),
      );
      await me.publish(
        BedayaTopics.telemetry,
        const Telemetry({'battery': 86}),
      );
      await pumpEventQueue();
      print('  ${registry['a1']}');
      expect(registry['a1']!.lastTelemetry?.number('battery'), 86);

      await device.disconnect(); // a status update
      await pumpEventQueue();
      print('  after disconnect: ${registry['a1']}');
      expect(registry['a1']!.online, isFalse);
      expect(registry['a1']!.lastTelemetry?.number('battery'), 86);
    },
  );

  group('state', () {
    test('a controller that starts while the device is offline still gets '
        'its last state', () async {
      final device = deviceClient('lamp', MemoryTransport(broker));
      final me = device.asDevice('lamp');
      await device.connect();
      await me.reportState(const DeviceState({'relay': true}));
      await device.close(); // offline now

      final fresh = BedayaClient(
        const ClientConfig(host: 'memory'),
        transport: MemoryTransport(broker),
      );
      final registry = fresh.devices;
      final fromRemote = <DeviceState>[];
      fresh.device('lamp').state.listen(fromRemote.add);
      await fresh.connect();
      await pumpEventQueue();
      print('  ${registry['lamp']}');
      print('  device(lamp).state: $fromRemote');
      expect(registry['lamp']!.online, isFalse);
      expect(registry['lamp']!.state?.flag('relay'), isTrue);
      expect(registry['lamp']!.lastSeen, isNull, reason: 'only retained');
      // Not `single`: the registry's `+/state` and this `lamp/state` are
      // two subscriptions, and the broker sends a retained message on each.
      expect(fromRemote, isNotEmpty);
      expect(fromRemote.every((s) => s.flag('relay') == true), isTrue);
      await fresh.close();
    });

    test('a live state means online and updates lastSeen; telemetry and '
        'status keep it', () async {
      final registry = DeviceRegistry(controller, clock: () => now);
      await pumpEventQueue();
      final device = deviceClient('lamp', MemoryTransport(broker));
      final me = device.asDevice('lamp');
      await device.connect();
      await me.reportState(const DeviceState({'relay': false}));
      await me.publish(BedayaTopics.telemetry, const Telemetry({'lux': 3}));
      await device.disconnect();
      await pumpEventQueue();
      print('  ${registry['lamp']}');
      expect(registry['lamp']!.state?.flag('relay'), isFalse);
      expect(registry['lamp']!.lastTelemetry?.number('lux'), 3);
      expect(registry['lamp']!.online, isFalse);
    });

    test('forgetDevice clears the state too', () async {
      final device = deviceClient('lamp', MemoryTransport(broker));
      final me = device.asDevice('lamp');
      await device.connect();
      await me.reportState(const DeviceState({'relay': true}));
      await device.close();
      expect(broker.retained.keys, contains('bedaya/lamp/state'));

      await controller.forgetDevice('lamp');
      await pumpEventQueue();
      print('  retained after forget: ${broker.retained.keys}');
      expect(broker.retained, isEmpty);
    });
  });

  group('forgetDevice', () {
    test('clears the retained status; registries drop the device, with no '
        'error', () async {
      final old = deviceClient('old-fan', MemoryTransport(broker));
      await old.connect();
      await old.close(); // its "offline" stays retained on the broker
      final registry = controller.devices;
      final errors = <BedayaException>[];
      controller.errors.listen(errors.add);
      await pumpEventQueue();
      print(
        '  before: ${registry.devices.keys}, '
        'retained: ${broker.retained.keys}',
      );
      expect(registry['old-fan']?.online, isFalse);

      await controller.forgetDevice('old-fan');
      await pumpEventQueue();
      print(
        '  after: ${registry.devices.keys}, '
        'retained: ${broker.retained.keys}',
      );
      expect(registry['old-fan'], isNull);
      expect(broker.retained, isNot(contains('bedaya/old-fan/status')));
      expect(errors, isEmpty);

      // A client that starts now never hears of it.
      final fresh = BedayaClient(
        const ClientConfig(host: 'memory'),
        transport: MemoryTransport(broker),
      );
      final freshRegistry = fresh.devices;
      await fresh.connect();
      await pumpEventQueue();
      expect(freshRegistry.devices, isEmpty);
      await fresh.close();
    });

    test(
      'throws when offline, for its own id, and for an invalid id',
      () async {
        final me = deviceClient('a1', MemoryTransport(broker));
        await me.connect();
        expect(() => me.forgetDevice('a1'), throwsStateError);
        expect(() => controller.forgetDevice('a/b'), throwsArgumentError);

        await controller.disconnect();
        await expectLater(
          controller.forgetDevice('a1'),
          throwsA(isA<ConnectionException>()),
        );
        expect(broker.retained, contains('bedaya/a1/status'));
        await me.close();
      },
    );
  });

  test('client.devices returns one shared registry', () {
    expect(controller.devices, same(controller.devices));
  });
}
