import 'package:bedaya_mqtt/bedaya_mqtt.dart';
import 'package:test/test.dart';

void main() {
  group('DeviceStatus', () {
    test('round-trips through JSON', () {
      for (final status in [
        DeviceStatus.onlineStatus,
        DeviceStatus.offlineStatus,
        const DeviceStatus(online: true, firmwareVersion: '1.2.0'),
      ]) {
        final json = status.toJson();
        print('  toJson()  →  $json');
        final back = DeviceStatus.fromJson(json);
        expect(back.online, status.online);
        expect(back.contractVersion, status.contractVersion);
        expect(back.firmwareVersion, status.firmwareVersion);
      }
    });

    test('always sends v; sends fw only when set', () {
      expect(DeviceStatus.onlineStatus.toJson(), {'online': true, 'v': 1});
      expect(
        const DeviceStatus(online: false, firmwareVersion: '2.0').toJson(),
        {'online': false, 'v': 1, 'fw': '2.0'},
      );
    });

    test('a status without v (from before versions) is version 1', () {
      final old = DeviceStatus.fromJson({'online': true});
      print('  {"online": true}  →  $old');
      expect(old.contractVersion, 1);
      expect(old.firmwareVersion, isNull);
    });

    test('reads a newer contract version as it is', () {
      final newer = DeviceStatus.fromJson({'online': true, 'v': 2, 'fw': 'x'});
      expect(newer.contractVersion, 2);
      expect(newer.firmwareVersion, 'x');
    });

    test('the package speaks version 1', () {
      expect(BedayaTopics.contractVersion, 1);
      expect(DeviceStatus.onlineStatus.contractVersion, 1);
    });

    test('fromJson throws when online is missing', () {
      expect(() => DeviceStatus.fromJson({}), throwsA(isA<TypeError>()));
    });

    test('fromJson throws when v is not an integer', () {
      expect(
        () => DeviceStatus.fromJson({'online': true, 'v': '1'}),
        throwsA(isA<TypeError>()),
      );
    });
  });
}
