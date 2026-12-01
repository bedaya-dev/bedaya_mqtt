import '../client/bedaya_client.dart';
import '../client/publish_result.dart';
import '../contract/bedaya_topics.dart';
import '../contract/messages/command.dart';
import '../contract/messages/command_ack.dart';
import '../contract/messages/device_state.dart';
import '../topic/topic.dart';

/// This client acting as a device: publish data and answer commands.
///
/// Get one with `client.asDevice(id)`, before connecting. The client then
/// publishes the device as online when it connects, and the broker
/// publishes it as offline (the Last Will) if the connection drops.
///
/// ```dart
/// final me = client.asDevice('a1');
/// await client.connect();
/// me.commands.listen((c) async {
///   // ... switch the relay ...
///   await me.reportState(DeviceState({'relay': true}));
///   await me.ack(c);
/// });
/// await me.publish(BedayaTopics.telemetry, Telemetry({'temp': 24.5}));
/// ```
///
/// Always answer every command with [ack], even when it fails, or the
/// controller waits until its timeout. Report your state with
/// [reportState] after every change and once after connecting.
class DeviceEndpoint {
  /// Use `client.asDevice(id)` instead.
  DeviceEndpoint(this._client, this.id, {this.firmwareVersion});

  final BedayaClient _client;

  /// This device's id, like `a1`.
  final String id;

  /// The firmware or app version this device reports in its status
  /// (`fw`), or `null`. Set with `client.asDevice(id, firmwareVersion: ...)`.
  final String? firmwareVersion;

  Map<String, String> get _params => {'deviceId': id};

  /// Publishes [value] on [topic] as this device.
  ///
  /// [topic] must have a `{deviceId}` param. Returns what happened to
  /// the message; see `BedayaClient.publish`.
  Future<PublishResult> publish<T>(Topic<T> topic, T value) =>
      _client.publish(topic, value, params: _params);

  /// Reports what this device is right now, on `{deviceId}/state`
  /// (retained). Send the **whole** state each time: it replaces the last
  /// one.
  ///
  /// Call it after every change (also one made by a command, before its
  /// [ack]) and once after connecting, so controllers show the real state
  /// instead of the last command they sent. While offline it is queued,
  /// so the broker gets the newest state after the reconnect.
  ///
  /// ```dart
  /// await me.reportState(DeviceState({'relay': relayOn}));
  /// ```
  Future<PublishResult> reportState(DeviceState state) =>
      publish(BedayaTopics.state, state);

  /// Commands sent to this device. With QoS 1 a command can arrive twice;
  /// compare [Command.id] if running it twice would be a problem.
  Stream<Command> get commands => _client
      .subscribe(BedayaTopics.command, params: _params)
      .map((m) => m.value);

  /// Answers [command]: success, or failure when [error] is given.
  Future<PublishResult> ack(Command command, {String? error}) => publish(
    BedayaTopics.commandAck,
    error == null
        ? CommandAck.success(command)
        : CommandAck.failure(command, error),
  );
}
