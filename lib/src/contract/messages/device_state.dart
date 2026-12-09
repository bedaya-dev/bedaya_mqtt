/// What a device *is* right now, as it reports it: its relay, its mode,
/// anything that stays the same until something changes it.
///
/// On the wire, on `{prefix}/{deviceId}/state`, a flat JSON object,
/// always retained (the broker keeps the last one for anyone who
/// subscribes later, also while the device is offline):
///
/// ```json
/// {"relay": true}
/// ```
///
/// The device is the source of truth: it sends its state after every
/// change, including a change made by a command, and once after it
/// connects. A controller shows this state, not the last command it sent,
/// because a command can time out, and a device can be switched by hand
/// or restart.
///
/// Each message is the **whole** state: it replaces the last one, it is
/// not merged with it.
///
/// ```dart
/// // Device, after switching the relay:
/// await me.reportState(DeviceState({'relay': true}));
/// // Controller:
/// final relay = client.devices['a1']?.state?.flag('relay'); // true/false/null
/// client.device('a1').state.listen((s) => print(s.flag('relay')));
/// ```
///
/// `Telemetry` is the other kind of data: readings that change by
/// themselves (temperature, battery) and are not retained.
///
/// The keys are up to the device. A board with a relay reports `relay`
/// (a boolean), because it understands `Command.relay`; a board without
/// one (a sensor, say) leaves it out, and `flag('relay')` gives `null`.
class DeviceState {
  /// Creates a state from values by name, like `{'relay': true}`.
  const DeviceState(this.values);

  /// Reads a state from its JSON object. Every key becomes a value.
  factory DeviceState.fromJson(Map<String, dynamic> json) => DeviceState(json);

  /// Every value by name. Values are JSON values: numbers, strings,
  /// booleans, lists or maps.
  final Map<String, Object?> values;

  /// The value called [name], or `null` if there is none.
  Object? operator [](String name) => values[name];

  /// The value called [name] as a boolean, or `null` if it is missing or
  /// not a JSON `true`/`false` (`1` and `"true"` are not booleans).
  bool? flag(String name) {
    final value = values[name];
    return value is bool ? value : null;
  }

  /// The value called [name] as a number, or `null` if it is missing or
  /// not a number.
  num? number(String name) {
    final value = values[name];
    return value is num ? value : null;
  }

  /// The value called [name] as a string, or `null` if it is missing or
  /// not a string.
  String? text(String name) {
    final value = values[name];
    return value is String ? value : null;
  }

  /// The JSON object for this state: a copy of [values].
  Map<String, dynamic> toJson() => {...values};

  @override
  String toString() => 'DeviceState($values)';
}
