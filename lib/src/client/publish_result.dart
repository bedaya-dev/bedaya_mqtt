import '../topic/topic.dart';

/// What `publish` did with a message.
///
/// ```dart
/// final result = await me.publish(BedayaTopics.telemetry, reading);
/// if (result == PublishResult.dropped) print('offline: reading not sent');
/// ```
///
/// Errors are not results: `publish` still throws, for example a
/// `ConnectionException` for an [OfflinePolicy.fail] topic while offline.
enum PublishResult {
  /// Sent on the current connection. For QoS 1 and 2 the broker has
  /// confirmed it; for QoS 0 it was handed to the network, with no
  /// confirmation.
  sent,

  /// Kept in the offline queue, to be sent after the next connect
  /// ([OfflinePolicy.queue]). It can still be lost later: see
  /// `MessageDroppedException` and `ClientConfig.queueTtl`.
  queued,

  /// Thrown away because the client was not connected
  /// ([OfflinePolicy.drop], like `BedayaTopics.telemetry`). Not reported
  /// anywhere else.
  dropped,
}
