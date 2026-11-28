import 'dart:convert';

import 'package:bedaya_mqtt/bedaya_mqtt.dart';
import 'package:test/test.dart';

void main() {
  group('DeviceState', () {
    test('round-trips through the state topic codec', () {
      const s = DeviceState({'relay': true, 'mode': 'auto', 'level': 3});
      final bytes = BedayaTopics.state.codec.encode(s);
      print('  on the wire: ${utf8.decode(bytes)}');
      expect(utf8.decode(bytes), '{"relay":true,"mode":"auto","level":3}');
      expect(BedayaTopics.state.codec.decode(bytes).values, s.values);
    });

    test('typed getters return null for a missing value or another type', () {
      const s = DeviceState({'relay': true, 'one': 1, 'mode': 'auto'});
      print(
        "  flag('relay') → ${s.flag('relay')}, "
        "flag('one') → ${s.flag('one')}, text('mode') → ${s.text('mode')}",
      );
      expect(s.flag('relay'), isTrue);
      expect(s.flag('one'), isNull);
      expect(s.number('one'), 1);
      expect(s.number('mode'), isNull);
      expect(s.text('mode'), 'auto');
      expect(s.text('relay'), isNull);
      expect(s['missing'], isNull);
    });

    test('toJson returns a copy', () {
      final values = <String, Object?>{'relay': false};
      final json = DeviceState(values).toJson()..['relay'] = true;
      expect(values['relay'], isFalse);
      expect(json['relay'], isTrue);
    });
  });
}
