import '../bedaya_topics.dart';

/// Whether a device is online, and which versions it runs.
///
/// On the wire, on `{prefix}/{deviceId}/status`, always retained (the
/// broker keeps the last one for anyone who subscribes later):
///
/// ```json
/// {"online": true, "v": 1, "fw": "1.2.0"}
/// ```
///
/// - `online`: whether the device is connected.
/// - `v`: the version of the Bedaya contract the device speaks
///   ([contractVersion]). It changes only when the contract changes in a
///   way that breaks old devices, so an app can talk to old and new
///   boards at the same time.
/// - `fw`: the device's own firmware or app version ([firmwareVersion]),
///   if it reports one. Left out otherwise.
///
/// Who sends it:
///
/// - The device, `{"online": true, ...}`, right after it connects.
/// - The device, `{"online": false, ...}`, when it disconnects on purpose.
/// - The **broker**, `{"online": false, ...}`, when the device drops off
///   without saying goodbye (power cut, lost WiFi). The device registers
///   this as its "Last Will" when connecting.
///
/// All three carry the same `v` and `fw`, so the versions stay known while
/// the device is offline.
///
/// The client does all of this for you in the device role
/// (`client.asDevice(id, firmwareVersion: ...)`). Read it with
/// `client.device(id).status`, or `client.devices[id]`.
///
/// "Last seen" is not in the payload. `client.devices` tracks it from when
/// messages arrive.
class DeviceStatus {
  /// Creates a status. [contractVersion] defaults to the version this
  /// package speaks, [BedayaTopics.contractVersion].
  const DeviceStatus({
    required this.online,
    this.contractVersion = BedayaTopics.contractVersion,
    this.firmwareVersion,
  });

  /// Reads a status from its JSON object.
  ///
  /// A status without `v` is version 1: devices sent no version before it
  /// was added, and all of them spoke version 1.
  ///
  /// Throws a `TypeError` if `online` is missing or not a boolean, if `v`
  /// is not an integer, or if `fw` is not a string.
  factory DeviceStatus.fromJson(Map<String, dynamic> json) => DeviceStatus(
    online: json['online'] as bool,
    contractVersion: json['v'] as int? ?? 1,
    firmwareVersion: json['fw'] as String?,
  );

  /// `{"online": true, "v": 1}`, without a firmware version.
  static const DeviceStatus onlineStatus = DeviceStatus(online: true);

  /// `{"online": false, "v": 1}`, without a firmware version.
  static const DeviceStatus offlineStatus = DeviceStatus(online: false);

  /// Whether the device is connected to the broker.
  final bool online;

  /// The version of the Bedaya contract the device speaks (`v`).
  ///
  /// Compare it with [BedayaTopics.contractVersion] to know whether the
  /// device speaks the same version as this package.
  final int contractVersion;

  /// The device's firmware or app version (`fw`), like `1.2.0`, or `null`
  /// if it doesn't report one. Free text: the package doesn't read it.
  final String? firmwareVersion;

  /// The JSON object for this status.
  Map<String, dynamic> toJson() => {
    'online': online,
    'v': contractVersion,
    if (firmwareVersion != null) 'fw': firmwareVersion,
  };

  @override
  String toString() =>
      'DeviceStatus(online: $online, v: $contractVersion'
      '${firmwareVersion == null ? '' : ', fw: $firmwareVersion'})';
}
