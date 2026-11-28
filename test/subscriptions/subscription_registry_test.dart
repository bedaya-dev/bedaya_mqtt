import 'package:bedaya_mqtt/src/subscriptions/subscription_registry.dart';
import 'package:bedaya_mqtt/src/transport/qos.dart';
import 'package:test/test.dart';

void main() {
  late SubscriptionRegistry registry;

  setUp(() => registry = SubscriptionRegistry());

  test('the first listener needs a subscribe', () {
    expect(registry.add('a/+', Qos.atMostOnce), Qos.atMostOnce);
    expect(registry.filters, {'a/+': Qos.atMostOnce});
  });

  test('a second listener with the same QoS does not', () {
    registry.add('a/+', Qos.atLeastOnce);
    expect(registry.add('a/+', Qos.atLeastOnce), isNull);
    expect(registry.add('a/+', Qos.atMostOnce), isNull);
  });

  test('a higher QoS needs a new subscribe', () {
    registry.add('a/+', Qos.atMostOnce);
    expect(registry.add('a/+', Qos.exactlyOnce), Qos.exactlyOnce);
    expect(registry.filters['a/+'], Qos.exactlyOnce);
  });

  test('only the last listener leaving needs an unsubscribe', () {
    registry.add('a/+', Qos.atMostOnce);
    registry.add('a/+', Qos.atMostOnce);
    print('  remove #1 → ${registry.remove('a/+')}');
    expect(registry.filters, isNotEmpty);
    expect(registry.remove('a/+'), isTrue);
    expect(registry.filters, isEmpty);
  });

  test('removing an unknown filter does nothing', () {
    expect(registry.remove('nope'), isFalse);
  });

  group('brokerFilters', () {
    test('drops the filters another one covers', () {
      registry
        ..add('bedaya/+/state', Qos.atLeastOnce)
        ..add('bedaya/lamp/state', Qos.atLeastOnce)
        ..add('bedaya/lamp/telemetry', Qos.atMostOnce);
      print('  ${registry.brokerFilters()}');
      expect(registry.brokerFilters(), {
        'bedaya/+/state': Qos.atLeastOnce,
        'bedaya/lamp/telemetry': Qos.atMostOnce,
      });
    });

    test('the cover gets the highest QoS of what it covers', () {
      registry
        ..add('bedaya/+/telemetry', Qos.atMostOnce)
        ..add('bedaya/a1/telemetry', Qos.exactlyOnce);
      expect(registry.brokerFilters(), {'bedaya/+/telemetry': Qos.exactlyOnce});
    });

    test('a refused filter covers nothing', () {
      registry
        ..add('bedaya/+/state', Qos.atLeastOnce)
        ..add('bedaya/lamp/state', Qos.atLeastOnce);
      expect(registry.brokerFilters(cannotCover: {'bedaya/+/state'}), {
        'bedaya/+/state': Qos.atLeastOnce,
        'bedaya/lamp/state': Qos.atLeastOnce,
      });
    });

    test('a wider cover takes over from a narrower one', () {
      registry
        ..add('bedaya/a1/#', Qos.atMostOnce)
        ..add('bedaya/a1/command/ack', Qos.atLeastOnce)
        ..add('bedaya/#', Qos.atMostOnce);
      expect(registry.brokerFilters(), {'bedaya/#': Qos.atLeastOnce});
    });
  });
}
