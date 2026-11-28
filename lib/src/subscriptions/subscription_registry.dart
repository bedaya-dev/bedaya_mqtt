import '../transport/qos.dart';
import '../transport/topic_filter.dart';

/// Remembers which filters are listened to, and how many listeners each
/// has.
///
/// Several streams can listen to the same filter. [brokerFilters] says
/// what the broker must be subscribed to for all of them: one subscription
/// per filter, minus the filters another one covers.
class SubscriptionRegistry {
  final Map<String, _Entry> _entries = {};

  /// Every filter with at least one listener, and its QoS.
  Map<String, Qos> get filters => {
    for (final MapEntry(:key, :value) in _entries.entries) key: value.qos,
  };

  /// What to subscribe to at the broker so every listener gets its
  /// messages exactly once: [filters] without the ones another filter
  /// covers (see [filterCovers]), each with the highest QoS of the filters
  /// it covers.
  ///
  /// Overlapping subscriptions would make some brokers (Mosquitto) send a
  /// message once per matching subscription, and every broker sends a
  /// retained message again on each subscribe.
  ///
  /// [cannotCover] are filters the broker refused: they can't stand in for
  /// the filters under them, which are then subscribed one by one.
  Map<String, Qos> brokerFilters({Set<String> cannotCover = const {}}) {
    bool covers(String wide, String narrow) =>
        wide != narrow &&
        !cannotCover.contains(wide) &&
        filterCovers(wide, narrow);

    final result = <String, Qos>{
      for (final MapEntry(key: filter, value: e) in _entries.entries)
        if (!_entries.keys.any((other) => covers(other, filter))) filter: e.qos,
    };
    for (final MapEntry(key: filter, value: e) in _entries.entries) {
      if (result.containsKey(filter)) continue;
      for (final wide in result.keys.toList()) {
        if (covers(wide, filter) && e.qos.index > result[wide]!.index) {
          result[wide] = e.qos;
        }
      }
    }
    return result;
  }

  /// Adds a listener for [filter].
  ///
  /// Returns the QoS to subscribe with if the transport must subscribe:
  /// the filter is new, or [qos] is higher than before. Returns `null` if
  /// the current subscription already covers it.
  Qos? add(String filter, Qos qos) {
    final entry = _entries[filter];
    if (entry == null) {
      _entries[filter] = _Entry(qos);
      return qos;
    }
    entry.count++;
    if (qos.index > entry.qos.index) {
      entry.qos = qos;
      return qos;
    }
    return null;
  }

  /// Removes a listener for [filter].
  ///
  /// Returns `true` if it was the last one, so the transport should
  /// unsubscribe.
  bool remove(String filter) {
    final entry = _entries[filter];
    if (entry == null) return false;
    entry.count--;
    if (entry.count > 0) return false;
    _entries.remove(filter);
    return true;
  }
}

class _Entry {
  _Entry(this.qos);

  Qos qos;
  int count = 1;
}
