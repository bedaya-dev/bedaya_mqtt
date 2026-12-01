import 'dart:async';
import 'dart:convert';
import 'dart:math';

import '../contract/bedaya_topics.dart';
import '../contract/messages/device_status.dart';
import '../device/device.dart';
import '../device/device_registry.dart';
import '../device/device_endpoint.dart';
import '../errors.dart';
import '../queue/memory_queue.dart';
import '../queue/message_queue.dart';
import '../reconnect/reconnect_manager.dart';
import '../subscriptions/subscription_registry.dart';
import '../topic/topic.dart';
import '../transport/mqtt_transport.dart';
import '../transport/qos.dart';
import '../transport/raw_message.dart';
import '../transport/topic_filter.dart';
import '../transport/transport_factory.dart';
import '../transport/transport_options.dart';
import 'bedaya_log.dart';
import 'client_config.dart';
import 'mqtt_connection_state.dart';
import 'publish_result.dart';
import 'topic_message.dart';

/// The entry point: connects to an MQTT broker, and sends and receives
/// typed messages.
///
/// ```dart
/// final client = BedayaClient(ClientConfig(host: 'broker.hivemq.com'));
/// await client.connect();
/// client.device('a1').on(BedayaTopics.telemetry).listen(print);
/// ```
///
/// What it does for you:
///
/// - **Prefix**: topics are written without a prefix, like
///   `{deviceId}/telemetry`. The client adds [ClientConfig.topicPrefix] when
///   sending and removes it from what arrives.
/// - **Reconnect**: if the connection drops, it retries (see
///   [ClientConfig.reconnect]) and then restores every subscription.
/// - **Offline queue**: [publish] while offline keeps the message and sends
///   it after the next connect.
/// - **Roles**: [device] to watch and command a device, [asDevice] to be
///   one.
///
/// To see what it is doing, set [ClientConfig.logger] (for example to
/// `print`).
class BedayaClient {
  /// Creates a client. It does not connect until [connect].
  ///
  /// Pass [transport] to use a custom connection, like `MemoryTransport`
  /// in tests. Otherwise a real one is made from [config]: TCP/TLS on
  /// native platforms, WebSocket in the browser.
  ///
  /// Pass [queue] to keep offline messages somewhere other than memory.
  /// Otherwise a `MemoryQueue` is made from [ClientConfig.maxQueueSize] and
  /// [ClientConfig.queueTtl].
  ///
  /// Throws an [ArgumentError] for an invalid [ClientConfig.topicPrefix] or
  /// certificate settings.
  BedayaClient(this.config, {MqttTransport? transport, MessageQueue? queue})
    : _queue =
          queue ??
          (config.maxQueueSize > 0
              ? MemoryQueue(maxSize: config.maxQueueSize, ttl: config.queueTtl)
              : null),
      _transport = transport ?? createTransport(_transportOptions(config)) {
    _checkPrefix(config.topicPrefix);
    _transportStates = _transport.states.listen(_onTransportState);
    // Before any stream listens, so the cache is up to date when a stream
    // sees a message.
    _retainedIncoming = _transport.messages.listen(_rememberRetained);
    if (config.logger != null) {
      // One listener for tracing, however many streams are open.
      _traceIncoming = _transport.messages.listen(
        (m) => _log(
          BedayaLogLevel.debug,
          'received ${m.topic}${m.retained ? ' (retained)' : ''} '
          '${_preview(m.payload)}',
        ),
      );
    }
    _reconnect = ReconnectManager(
      policy: config.reconnect,
      connect: () => _transport.connect(lastWill: _lastWill),
      abandon: _transport.disconnect,
      onRetryScheduled: (attempt, delay) {
        _log(BedayaLogLevel.info, 'reconnect #$attempt in $delay');
        _setState(Reconnecting(attempt: attempt, nextDelay: delay));
      },
      onAttemptFailed: (attempt, error) =>
          _log(BedayaLogLevel.warning, 'reconnect #$attempt failed', error),
      onReconnected: () => _restoring = _onConnected(),
      onGaveUp: (error) {
        _log(BedayaLogLevel.error, 'gave up reconnecting', error);
        _setState(
          Failed(error ?? const ConnectionException('Gave up reconnecting')),
        );
      },
    );
  }

  /// The settings this client was created with.
  final ClientConfig config;

  final MqttTransport _transport;
  final MessageQueue? _queue;
  final SubscriptionRegistry _registry = SubscriptionRegistry();
  late final ReconnectManager _reconnect;
  late final StreamSubscription<TransportState> _transportStates;
  StreamSubscription<RawMessage>? _traceIncoming;

  final StreamController<MqttConnectionState> _states =
      StreamController.broadcast();
  final StreamController<BedayaException> _errors =
      StreamController.broadcast();

  MqttConnectionState _state = const Disconnected();

  /// Sent to the broker on connect; the broker publishes it if we drop.
  /// Set by [asDevice].
  RawMessage? _lastWill;
  DeviceEndpoint? _endpoint;
  DeviceRegistry? _devices;

  /// True while [disconnect] runs, so its own "disconnected" is not taken
  /// for a dropped connection.
  bool _disconnecting = false;

  /// True while the offline queue is being sent. New messages then wait
  /// behind it, so nothing overtakes an older message.
  bool _draining = false;

  /// The latest run of [_onConnected], so the first connect can wait for
  /// it (see [_retryFirstConnect]). Includes sending the queue.
  Future<void>? _restoring;

  /// Whether a connect has succeeded before, to tell a
  /// [SubscriptionException] after a reconnect from one on the first connect.
  bool _connectedBefore = false;

  /// Completes once the latest connect has restored the subscriptions and,
  /// as a device, published "online"; before the queue is sent. Commands
  /// wait for this, not for the queue ([_publishBefore]), and so does
  /// [disconnect], so its "offline" can never go out before that "online".
  Future<void> _ready = Future<void>.value();

  /// The broker's answer to each subscription on the current connection,
  /// by full filter: completes on SUBACK, throws a [SubscriptionException]
  /// (with its context) on a refusal and a [ConnectionException] if the
  /// connection ends first. Set when the request goes out, cleared on
  /// every connect and when the last listener of a filter leaves. Commands
  /// wait here for their ack subscription ([_publishBefore]).
  final Map<String, Future<void>> _confirmations = {};

  /// What the broker is subscribed to on this connection, with its QoS:
  /// the [SubscriptionRegistry.brokerFilters] of the last [_syncBroker].
  /// Cleared on every connect.
  final Map<String, Qos> _brokerFilters = {};

  /// Filters the broker refused on this connection. They can't cover
  /// other filters, which are then subscribed one by one.
  final Set<String> _refused = {};

  /// The retained messages the broker sent on this connection, by topic,
  /// kept up to date by later messages on the same topic. A new stream
  /// whose filter is already covered sends no SUBSCRIBE, so the broker
  /// sends it no retained message: it gets these instead.
  final Map<String, RawMessage> _retained = {};
  late final StreamSubscription<RawMessage> _retainedIncoming;

  /// Counts connections, so a stream can tell a retained message sent
  /// again on the same connection (a duplicate) from one after a
  /// reconnect.
  int _connection = 0;

  /// Every [subscribe] stream that is being listened to; [close] ends
  /// them. A stream leaves this set when it is cancelled.
  final Set<StreamController<Object?>> _listenedStreams = {};

  /// Set by [close]. A [subscribe] stream listened to after it ends at once.
  bool _closed = false;

  /// Run by [close], for state other parts keep per client (see
  /// [onClientClose]).
  final List<Future<void> Function()> _closeCallbacks = [];

  /// The [connect] in progress, shared by every caller until it ends.
  Future<void>? _connecting;

  /// Set by [disconnect] to cancel the [connect] in progress.
  bool _connectCancelled = false;

  // --------------------------------------------------------------------
  // State
  // --------------------------------------------------------------------

  /// The current connection state: [Disconnected], [Connecting],
  /// [Connected], [Reconnecting] or [Failed].
  MqttConnectionState get connectionState => _state;

  /// Every change of [connectionState]. Only new changes arrive; read
  /// [connectionState] for the current one.
  Stream<MqttConnectionState> get connectionStates => _states.stream;

  /// Problems that don't belong to one call:
  ///
  /// - [DecodeException]: a payload that could not be decoded. The message
  ///   is skipped, and your stream keeps going.
  /// - [MessageDroppedException]: the offline queue was full.
  /// - [SubscriptionException]: the broker answered a subscription with a
  ///   failure code (SUBACK 0x80), or the request could not be sent. The
  ///   stream gets nothing; it never gets an error event. Its `context`
  ///   says when: first connect, reconnect, or a new listener.
  /// - [ConnectionException]: a subscribe or unsubscribe that failed for
  ///   another reason.
  ///
  /// Bad messages are skipped instead of breaking your streams, because
  /// anyone on a shared broker can publish to your topics.
  Stream<BedayaException> get errors => _errors.stream;

  /// How many messages are waiting in the offline queue.
  int get queuedMessages => _queue?.length ?? 0;

  // --------------------------------------------------------------------
  // Connection
  // --------------------------------------------------------------------

  /// Connects to the broker.
  ///
  /// Once connected, it subscribes to every topic that is already being
  /// listened to. In the device role it also publishes the device as
  /// online. Then it sends what was queued while offline.
  ///
  /// Completes once the connection setup is done: subscriptions restored
  /// and one attempt at sending the offline queue made. If the connection
  /// drops during that, it still completes; what was not sent stays
  /// queued, and the client is then `Reconnecting` by itself. So a
  /// completed connect() does not mean "connected right now": watch
  /// [connectionStates] for that.
  ///
  /// If the connection drops later, the client reconnects by itself (see
  /// [ClientConfig.reconnect]).
  ///
  /// If this first attempt fails:
  /// - By default, throws a [ConnectionException] right away, so mistakes
  ///   like a wrong host show up at once.
  /// - With [ClientConfig.retryFirstConnect], keeps retrying like a
  ///   reconnect (`Reconnecting` states) and completes once connected.
  ///   Throws a [ConnectionException] if [ReconnectPolicy.maxAttempts]
  ///   runs out.
  ///
  /// If [disconnect] or [close] is called before this completes, the
  /// attempt is cancelled: the client stays disconnected and this throws a
  /// [ConnectionException].
  ///
  /// Calling it again while a connect is in progress returns the same
  /// future, so every caller waits for the same result. Does nothing if
  /// already connected, or while reconnecting after a drop.
  Future<void> connect() {
    final pending = _connecting;
    if (pending != null) return pending;
    if (_state is Connected || _state is Reconnecting) return Future.value();

    // Cleared inside the attempt, before its future completes, so a caller
    // that awaited it and calls connect() again starts a new attempt.
    late final Future<void> attempt;
    attempt = () async {
      try {
        await _connectOnce();
      } finally {
        if (identical(_connecting, attempt)) _connecting = null;
      }
    }();
    return _connecting = attempt;
  }

  Future<void> _connectOnce() async {
    _connectCancelled = false;
    _log(BedayaLogLevel.info, 'connecting to ${_address()}');
    _setState(const Connecting());
    try {
      await _transport.connect(lastWill: _lastWill);
    } on ConnectionException catch (e) {
      if (_connectCancelled) throw ConnectionException(_cancelled, e);
      if (!config.retryFirstConnect || !config.reconnect.enabled) {
        _log(BedayaLogLevel.error, 'connect failed', e);
        _setState(Failed(e));
        rethrow;
      }
      _log(BedayaLogLevel.warning, 'connect failed, retrying', e);
      await _retryFirstConnect();
      return;
    }

    if (_connectCancelled) {
      // disconnect() ran while the transport was connecting. It already
      // set Disconnected; close what just opened, without going online.
      _log(
        BedayaLogLevel.info,
        'connected, but the client was closed or disconnected',
      );
      await _transport.disconnect();
      throw const ConnectionException(_cancelled);
    }
    await (_restoring = _onConnected());
  }

  static const _cancelled =
      'the client was closed or disconnected before the connect completed';

  /// Retries the first connect with the reconnect policy, and waits for
  /// the end: connected, gave up, or disconnect() was called.
  Future<void> _retryFirstConnect() async {
    final end = _states.stream.firstWhere(
      (s) => s is Connected || s is Failed || s is Disconnected,
    );
    _reconnect.start();

    switch (await end) {
      case Connected():
        // Wait for resubscribe, online status and the queue, like a
        // normal connect does.
        await _restoring;
      case Failed(:final error):
        throw error is ConnectionException
            ? error
            : ConnectionException('Could not connect', error);
      case _:
        throw const ConnectionException(_cancelled);
    }
  }

  /// Runs after every successful connect, first or reconnect.
  ///
  /// The order matters: subscriptions first (so nothing is missed), then
  /// the online status, then the queue.
  Future<void> _onConnected() async {
    final ready = Completer<void>();
    _ready = ready.future;
    // A new connection: answers from the old one say nothing about it,
    // and the broker remembers none of our subscriptions.
    _confirmations.clear();
    _brokerFilters.clear();
    _refused.clear();
    _retained.clear();
    _connection++;
    _log(BedayaLogLevel.info, 'connected');
    _setState(const Connected());
    try {
      // Clean session: the broker forgot our subscriptions, so restore
      // them first, before anything can be missed. All requests go out at
      // once; then we wait until the broker has answered every one. A
      // refused one is reported and the others carry on; a dropped
      // connection ends the restore (the next reconnect starts it again).
      final context = _connectedBefore
          ? SubscriptionContext.reconnect
          : SubscriptionContext.firstConnect;
      _connectedBefore = true;
      if (_registry.filters.isNotEmpty) {
        _log(
          BedayaLogLevel.debug,
          'restoring ${_registry.filters.length} subscriptions',
        );
      }
      await _syncBroker(context);

      final endpoint = _endpoint;
      if (endpoint != null) {
        // Straight to the transport: a stale "online" must never be queued.
        _log(BedayaLogLevel.info, 'device "${endpoint.id}" is online');
        await _transport.publish(_statusMessage(endpoint, online: true));
      }

      ready.complete();
      await _drainQueue();
    } on ConnectionException catch (e) {
      // Dropped again while restoring. _onTransportState starts another
      // round of retries, and what's left in the queue stays there.
      _log(BedayaLogLevel.warning, 'connection lost while restoring', e);
    } finally {
      if (!ready.isCompleted) ready.complete();
    }
  }

  /// Sends the offline queue in order. Each QoS 1 or 2 message waits for
  /// the broker's ack before the next one goes. Messages published
  /// meanwhile join the end of the queue and are sent in the same run.
  ///
  /// Throws a [ConnectionException] if the connection drops; the message
  /// being sent and the rest stay queued.
  Future<void> _drainQueue() async {
    final queue = _queue;
    if (queue == null || _draining || queue.length == 0) return;
    _draining = true;
    try {
      _log(BedayaLogLevel.info, 'sending ${queue.length} queued messages');
      await queue.drain(_transport.publish);
    } finally {
      _draining = false;
    }
  }

  /// Disconnects on purpose, and stops any reconnecting.
  ///
  /// In the device role, publishes the device as offline first, because
  /// the broker only sends the Last Will when a connection drops. Queued
  /// messages are kept for the next [connect].
  ///
  /// If a [connect] is still connecting, it is cancelled and throws. A
  /// connection attempt already on the wire is allowed to finish and is
  /// then closed, so this can take as long as one connect attempt. If the
  /// connect is already connected and sending the offline queue, this does
  /// not wait for the queue: it closes the connection, the rest of the
  /// queue stays for the next [connect], and that connect completes.
  ///
  /// When this completes, nothing is connected and nothing will reconnect,
  /// even if the connection dropped meanwhile.
  Future<void> disconnect() async {
    // From the first line: a connection that drops while we wait below is
    // not a reason to reconnect (see _onTransportState).
    _disconnecting = true;
    try {
      _reconnect.stop();

      final pending = _connecting;
      if (pending != null && _state is! Connected) {
        _log(BedayaLogLevel.info, 'disconnect: cancelling the connect');
        _connectCancelled = true;
        _setState(const Disconnected());
        await pending.then<void>((_) {}, onError: (Object _) {});
        await _reconnect.settled;
        return;
      }
      // A reconnect attempt that was connecting closes what it opened.
      await _reconnect.settled;

      if (_state is! Connected) {
        // Not reached with a connect() in progress today (that is the
        // cancel above, and a drop now leaves the state alone), but the
        // promise below must not depend on that.
        if (pending != null) {
          await pending.then<void>((_) {}, onError: (Object _) {});
        }
        if (_state is! Disconnected) {
          _log(BedayaLogLevel.info, 'disconnected (was ${_state.runtimeType})');
          _setState(const Disconnected());
        }
        return;
      }

      _log(BedayaLogLevel.info, 'disconnecting');
      // A (re)connect may still be restoring. Let its "online" go out
      // first, so our "offline" comes after it. Not long: on a dead link
      // the Last Will says "offline" anyway. This does not wait for the
      // offline queue.
      await _ready.timeout(const Duration(seconds: 2), onTimeout: () {});

      final endpoint = _endpoint;
      if (endpoint != null) {
        _log(BedayaLogLevel.info, 'device "${endpoint.id}" is offline');
        // Straight to the transport, never the queue: a stale "offline"
        // sent after the next connect would contradict its "online". Wait
        // for the broker's ack, but not long: if the link is already dead,
        // the Last Will says "offline" for us.
        try {
          await _transport
              .publish(_statusMessage(endpoint, online: false))
              .timeout(const Duration(seconds: 2));
        } on Object catch (e) {
          _log(
            BedayaLogLevel.warning,
            'offline status not confirmed; the Last Will covers it',
            e,
          );
        }
      }
      await _transport.disconnect();

      // A connect() still sending the offline queue fails fast now that
      // the connection is closed; what it had not sent stays queued. Wait
      // for it, so a connect() after this one starts a new attempt.
      if (pending != null) {
        await pending.then<void>((_) {}, onError: (Object _) {});
      }
      _log(BedayaLogLevel.info, 'disconnected');
      _setState(const Disconnected());
    } finally {
      // In case anything started it while we waited.
      _reconnect.stop();
      _disconnecting = false;
    }
  }

  /// Tries to reconnect right away instead of waiting for the next retry.
  ///
  /// Useful when the app knows the network is back (for example from
  /// `connectivity_plus`): after a few failed attempts the wait reaches
  /// [ReconnectPolicy.maxDelay], 30 seconds by default.
  ///
  /// Only acts while [Reconnecting] and waiting for the next attempt
  /// (also with [ClientConfig.retryFirstConnect]). It is the same attempt
  /// the client was waiting for, so [ReconnectPolicy.maxAttempts] counts
  /// it once. Returns `true` if an attempt started, `false` if there was
  /// nothing to do: connected, an attempt already connecting,
  /// [Disconnected] or [Failed] (call [connect] for those).
  ///
  /// If this attempt fails, the backoff starts over: the next attempt
  /// comes after [ReconnectPolicy.initialDelay] (1 second by default), not
  /// after [ReconnectPolicy.maxDelay]. That matters because network events
  /// often come in a burst (mobile data first, then Wi-Fi a second later),
  /// and an attempt started by the first event can fail while the phone
  /// switches networks.
  ///
  /// ```dart
  /// Connectivity().onConnectivityChanged.listen((_) => client.reconnectNow());
  /// ```
  ///
  /// On Android, an app in the background can lose the network while the
  /// phone is still online, and no network event comes when it is back in
  /// the foreground. Call this on resume too:
  ///
  /// ```dart
  /// AppLifecycleListener(onResume: client.reconnectNow);
  /// ```
  bool reconnectNow() {
    if (_state is! Reconnecting) return false;
    final started = _reconnect.retryNow();
    if (started) _log(BedayaLogLevel.info, 'reconnect now (skipping the wait)');
    return started;
  }

  /// Disconnects and closes every stream of this client: [connectionStates],
  /// [errors], [devices], and every stream from [subscribe] (so also
  /// `device(...).on(...)`, `device(...).status` and `commands`). Their
  /// listeners get `done`, so an `await for` over one of them ends. The
  /// client can't be used after; a [subscribe] stream listened to after
  /// this ends at once.
  Future<void> close() async {
    _closed = true;
    for (final callback in _closeCallbacks) {
      await callback();
    }
    _closeCallbacks.clear();
    await _devices?.close();
    await disconnect();
    // Listeners get `done`; each stream's onCancel then stops listening to
    // the transport. Not awaited: a single-subscription controller's
    // close() completes only once its listener has taken the done event.
    for (final stream in [..._listenedStreams]) {
      unawaited(stream.close());
    }
    _listenedStreams.clear();
    // Not awaited: see cancelNow.
    cancelNow(_retainedIncoming);
    cancelNow(_traceIncoming);
    cancelNow(_transportStates);
    await _states.close();
    await _errors.close();
  }

  /// Called by the transport on every state change. Notices a connection
  /// that dropped by itself, and starts reconnecting.
  void _onTransportState(TransportState state) {
    // The second check skips late events from a connection that is
    // already back.
    final dropped =
        state == TransportState.disconnected &&
        _transport.state == TransportState.disconnected &&
        _state is Connected &&
        !_disconnecting;
    if (!dropped) return;

    _log(BedayaLogLevel.warning, 'connection lost');
    if (config.reconnect.enabled) {
      _reconnect.start();
    } else {
      _log(BedayaLogLevel.info, 'not reconnecting: ReconnectPolicy.never()');
      _setState(const Disconnected());
    }
  }

  // --------------------------------------------------------------------
  // Roles
  // --------------------------------------------------------------------

  /// Every device seen on the broker, with its online status and last
  /// seen time. Starts listening the first time it is used.
  DeviceRegistry get devices => _devices ??= DeviceRegistry(this);

  /// Talks to device [id] as a controller: listen to it and send it
  /// commands. Cheap: call it as often as you like.
  ///
  /// Throws an [ArgumentError] if [id] is empty or contains `/`, `+` or
  /// `#`.
  DeviceRemote device(String id) {
    _checkDeviceId(id);
    return DeviceRemote(this, id);
  }

  /// Removes device [id] from the broker's memory: clears its retained
  /// state and status with empty retained messages.
  ///
  /// The broker keeps the last status of every device id that ever
  /// connected, so old or renamed ids show up in [devices] as offline
  /// devices forever. After this, clients that start don't see [id], and
  /// [devices] removes it in every client that is listening. Telemetry
  /// is not retained, so there is nothing else to clear.
  ///
  /// Meant for a device that is gone. One that is still running comes
  /// back with its next message, and publishes `online` again on its next
  /// connect.
  ///
  /// Completes when the broker confirms it. Throws a [ConnectionException]
  /// if not connected (it is never queued: sent late, it could erase the
  /// status of a device that came back meanwhile), an [ArgumentError] for
  /// an invalid [id], and a [StateError] if this client is device [id].
  ///
  /// ```dart
  /// await client.forgetDevice('old-fan');
  /// ```
  Future<void> forgetDevice(String id) async {
    _checkDeviceId(id);
    if (_endpoint?.id == id) {
      throw StateError('This client is device "$id"; it can\'t forget itself');
    }
    if (_state is! Connected) {
      throw ConnectionException('Not connected; could not forget "$id"');
    }
    _log(BedayaLogLevel.info, 'forget device "$id"');
    // State first: once the status is gone, the device is gone.
    for (final topic in [BedayaTopics.state, BedayaTopics.status]) {
      await _transport.publish(
        RawMessage(
          _addPrefix(topic.pattern.resolve({'deviceId': id})),
          const [],
          qos: topic.qos,
          retained: true,
        ),
      );
    }
  }

  /// Acts as device [id]: publish data and receive commands.
  ///
  /// Call this **before** [connect], because the device's Last Will
  /// (offline status) is sent when connecting. A client can be only one
  /// device; calling this again with the same [id] and [firmwareVersion]
  /// returns the same endpoint.
  ///
  /// [firmwareVersion] (like `1.2.0`, or your app's version for a phone
  /// acting as a device) goes in every status this device sends, as `fw`,
  /// next to the contract version `v`: when online, when going offline,
  /// and in the Last Will. Controllers read it from
  /// `DeviceInfo.firmwareVersion`.
  ///
  /// Throws a [StateError] if connected, or if this client is already a
  /// different device (or the same one with another [firmwareVersion]),
  /// and an [ArgumentError] if [firmwareVersion] is empty.
  DeviceEndpoint asDevice(String id, {String? firmwareVersion}) {
    final existing = _endpoint;
    if (existing != null) {
      if (existing.id == id && existing.firmwareVersion == firmwareVersion) {
        return existing;
      }
      throw StateError(
        'This client is already device "${existing.id}"'
        '${existing.id == id ? ' (firmware ${existing.firmwareVersion})' : ''}',
      );
    }
    if (_state is Connected || _state is Connecting || _state is Reconnecting) {
      throw StateError(
        'Call asDevice before connect, so the Last Will can be set',
      );
    }
    _checkDeviceId(id);
    if (firmwareVersion != null && firmwareVersion.isEmpty) {
      throw ArgumentError.value(
        firmwareVersion,
        'firmwareVersion',
        'must not be empty; leave it null instead',
      );
    }

    final endpoint = DeviceEndpoint(this, id, firmwareVersion: firmwareVersion);
    final will = _statusMessage(endpoint, online: false);
    _log(
      BedayaLogLevel.info,
      'acting as device "$id" (Last Will: offline on ${will.topic})',
    );
    _lastWill = will;
    return _endpoint = endpoint;
  }

  /// The status message of [endpoint], with its versions.
  RawMessage _statusMessage(DeviceEndpoint endpoint, {required bool online}) =>
      _encode(
        BedayaTopics.status,
        DeviceStatus(online: online, firmwareVersion: endpoint.firmwareVersion),
        {'deviceId': endpoint.id},
      );

  // --------------------------------------------------------------------
  // Publish and subscribe
  // --------------------------------------------------------------------

  /// Publishes [value] on [topic], with [params] filling the pattern.
  ///
  /// ```dart
  /// await client.publish(
  ///   BedayaTopics.telemetry,
  ///   Telemetry({'temp': 24.5}),
  ///   params: {'deviceId': 'a1'},
  /// ); // → bedaya/a1/telemetry
  /// ```
  ///
  /// Returns what happened to the message, as a [PublishResult]. You may
  /// ignore it.
  ///
  /// When connected, the future completes with [PublishResult.sent] once
  /// the broker has the message: right away for QoS 0, and when the
  /// broker confirms it for QoS 1 and 2.
  ///
  /// While offline, or if the connection drops before the broker confirms
  /// the message, [Topic.offline] decides:
  /// - [OfflinePolicy.queue] (the default): the message goes into the
  ///   offline queue and is sent again after the next connect (so it may
  ///   arrive twice, which QoS 1 allows). Completes with
  ///   [PublishResult.queued] once it is queued. If the queue is full, its
  ///   oldest message is dropped and reported on [errors].
  /// - [OfflinePolicy.drop]: the message is thrown away; completes with
  ///   [PublishResult.dropped].
  /// - [OfflinePolicy.fail]: throws a [ConnectionException].
  ///
  /// Messages of `queue` topics leave in the order they were published:
  /// while older ones are still being sent after a reconnect, a new one
  /// joins the end of the queue. Messages of `drop` and `fail` topics never
  /// wait behind the queue.
  ///
  /// With a [deadline], the message is never queued, whatever the policy:
  /// if offline, it waits for the connection until [deadline], and
  /// completes with [PublishResult.sent]; if the broker has not confirmed
  /// it by then, it throws a
  /// [PublishDeadlineException]. It is never sent after the deadline.
  /// `DeviceRemote.send` uses this for commands.
  ///
  /// Throws an [ArgumentError] if a param is missing or invalid, and a
  /// [ConnectionException] if offline with the queue turned off.
  Future<PublishResult> publish<T>(
    Topic<T> topic,
    T value, {
    Map<String, String> params = const {},
    DateTime? deadline,
  }) async {
    final message = _encode(topic, value, params);
    if (deadline != null) {
      await _publishBefore(message, deadline);
      return PublishResult.sent;
    }

    final queue = _queue;
    // Only queued topics keep their order behind older queued messages.
    final behindQueue =
        topic.offline == OfflinePolicy.queue &&
        queue != null &&
        (_draining || queue.length > 0);
    var unconfirmed = false;
    if (_state is Connected && !behindQueue) {
      try {
        _log(
          BedayaLogLevel.debug,
          'publish ${message.topic} ${_preview(message.payload)}',
        );
        await _transport.publish(message);
        return PublishResult.sent;
      } on ConnectionException {
        // The connection dropped before the broker confirmed it. Handle it
        // as offline, below.
        unconfirmed = true;
      }
    }

    switch (topic.offline) {
      case OfflinePolicy.drop:
        _log(BedayaLogLevel.debug, 'offline: dropped ${message.topic}');
        return PublishResult.dropped;
      case OfflinePolicy.fail:
        throw ConnectionException(
          'Not connected; ${message.topic} is not queued (OfflinePolicy.fail)',
        );
      case OfflinePolicy.queue:
        break;
    }

    if (queue == null) throw const ConnectionException('Not connected');
    final dropped = queue.enqueue(message);
    final waiting = '(${queue.length} waiting)';
    _log(
      BedayaLogLevel.debug,
      unconfirmed
          ? 'not confirmed before the connection ended: queued '
                '${message.topic} again $waiting'
          : _state is Connected
          ? 'queued ${message.topic} behind older messages $waiting'
          : 'offline: queued ${message.topic} $waiting',
    );
    if (_state is Connected &&
        _transport.state == TransportState.connected &&
        !_draining) {
      // Connected but nothing is sending the queue (it filled up while a
      // send was in flight): start sending it.
      unawaited(
        _drainQueue().catchError(
          (Object e) => _log(
            BedayaLogLevel.warning,
            'connection lost while sending the queue',
            e,
          ),
          test: (e) => e is ConnectionException,
        ),
      );
    }
    if (dropped != null) {
      _error(
        MessageDroppedException(
          'Offline queue is full; dropped the oldest message '
          '(to ${dropped.message.topic})',
        ),
      );
    }
    return PublishResult.queued;
  }

  /// Publishes [message] straight to the transport, never to the queue,
  /// waiting for the connection until [deadline].
  ///
  /// After a (re)connect it waits for [_ready] first, so the subscriptions
  /// are back before the message goes out. Otherwise a fast answer, like a
  /// command ack, could arrive before we listen again. It does not wait for
  /// the offline queue to be sent.
  ///
  /// With [afterSubscribed] (a full filter that is being listened to), it
  /// also waits until the broker has confirmed that subscription on the
  /// current connection, so the answer can't be missed. If the broker
  /// refuses it, this throws that [SubscriptionException] and the message
  /// is not sent.
  Future<void> _publishBefore(
    RawMessage message,
    DateTime deadline, {
    String? afterSubscribed,
  }) async {
    while (true) {
      if (_state is Connected) {
        await _ready;
        var left = deadline.difference(DateTime.now());
        var subscribed = true;
        if (afterSubscribed != null &&
            _state is Connected &&
            left > Duration.zero) {
          subscribed = await _confirmed(afterSubscribed, message, left);
          left = deadline.difference(DateTime.now());
        }
        if (subscribed && _state is Connected && left > Duration.zero) {
          _log(
            BedayaLogLevel.debug,
            'publish ${message.topic} ${_preview(message.payload)}',
          );
          try {
            // For QoS 1 and 2 this waits for the broker's confirmation,
            // but never past the deadline.
            await _transport.publish(message).timeout(left);
            return;
          } on TimeoutException {
            // Sent, but not confirmed in time: it may still arrive. It is
            // not sent again.
            _log(
              BedayaLogLevel.warning,
              'not confirmed before its deadline: ${message.topic}',
            );
            throw PublishDeadlineException(
              '${message.topic} was sent but the broker did not confirm it '
              'before the deadline; it may still arrive, and will not be '
              'sent again',
            );
          } on ConnectionException {
            // Dropped before the broker confirmed it. It may or may not
            // have arrived; if there is time left, send it again after the
            // reconnect (so it may arrive twice, which QoS 1 allows).
          }
        }
      }

      final remaining = deadline.difference(DateTime.now());
      if (remaining <= Duration.zero) break;
      // Info, not debug: it explains a delay the user can see (a command
      // that seems to hang while the client reconnects).
      _log(
        BedayaLogLevel.info,
        'offline: ${message.topic} waits up to $remaining for the connection',
      );
      try {
        await _states.stream
            .firstWhere((s) => s is Connected)
            .timeout(remaining);
      } on TimeoutException {
        break;
      } on StateError {
        throw const ConnectionException('The client was closed');
      }
    }

    _log(
      BedayaLogLevel.warning,
      'not sent before its deadline: ${message.topic}',
    );
    throw PublishDeadlineException(
      'Not connected; ${message.topic} was not sent before its deadline '
      'and will not be sent later',
    );
  }

  /// Waits for the broker's answer to the subscription of [filter] on the
  /// current connection, for at most [left]. True once confirmed (or if
  /// there is nothing to wait for), false if the connection ended first.
  /// Throws the [SubscriptionException] if the broker refused it, and a
  /// [PublishDeadlineException] (nothing sent) if [left] runs out.
  Future<bool> _confirmed(
    String filter,
    RawMessage message,
    Duration left,
  ) async {
    final (via, answer) = _confirmationFor(filter);
    if (answer == null) return true;
    try {
      await answer.timeout(left);
      return true;
    } on SubscriptionException {
      // A wider filter that covered this one was refused. It is now
      // subscribed on its own (see _subscribe): wait for that instead.
      if (via != filter && _confirmationFor(filter).$2 != answer) {
        return _confirmed(filter, message, left);
      }
      rethrow;
    } on ConnectionException {
      // This answer belongs to a connection that is gone. Forget it, so
      // the loop can't spin on it before the state catches up; the
      // reconnect asks again.
      if (identical(_confirmations[via], answer)) {
        _confirmations.remove(via);
      }
      return false;
    } on TimeoutException {
      _log(
        BedayaLogLevel.warning,
        'subscription to $filter not confirmed before the deadline of '
        '${message.topic}',
      );
      throw PublishDeadlineException(
        'The broker did not confirm the subscription to $filter before the '
        'deadline; ${message.topic} was not sent and will not be sent later',
      );
    }
  }

  /// The broker's answer that [filter] depends on: its own subscription,
  /// or the one of the filter that covers it. With the filter it came from.
  (String, Future<void>?) _confirmationFor(String filter) {
    final own = _confirmations[filter];
    if (own != null) return (filter, own);
    for (final wide in _brokerFilters.keys) {
      if (!_refused.contains(wide) && filterCovers(wide, filter)) {
        return (wide, _confirmations[wide]);
      }
    }
    return (filter, null);
  }

  /// Listens to [topic]. Params in [params] are fixed; the others match
  /// anything.
  ///
  /// ```dart
  /// // Every device:
  /// client.subscribe(BedayaTopics.telemetry).listen((m) {
  ///   print('${m.params['deviceId']}: ${m.value}');
  /// });
  /// // Only device a1:
  /// client.subscribe(BedayaTopics.telemetry, params: {'deviceId': 'a1'});
  /// ```
  ///
  /// The subscription starts when the stream is listened to (even before
  /// [connect]) and ends when it is cancelled. [close] ends the stream
  /// (`done`); [disconnect] doesn't, it only pauses the messages. Messages that fail to
  /// decode are skipped and reported on [errors]. An empty payload on a
  /// retained topic means the retained message was cleared: it is skipped
  /// without an error.
  ///
  /// If the broker answers the subscription with a failure code (some
  /// brokers do for an ACL refusal; Mosquitto doesn't), a
  /// [SubscriptionException] is reported on [errors] and the stream simply
  /// gets nothing; it never gets an error event. The client asks again
  /// after every reconnect, so fixing the ACL is enough.
  ///
  /// Streams whose filters overlap (`bedaya/+/state` and
  /// `bedaya/lamp/state`) still get each message once: the broker is only
  /// subscribed to the wider filter, and a stream that starts later gets
  /// the retained messages from the client's memory. So the
  /// [SubscriptionException] may name the wider filter. If the broker
  /// refuses the wider one, the narrower ones are subscribed on their own.
  Stream<TopicMessage<T>> subscribe<T>(
    Topic<T> topic, {
    Map<String, String> params = const {},
  }) => _subscribeTopic(topic, params);

  /// [subscribe], plus [onCleared] for a cleared retained topic (empty
  /// payload), with the params of its topic. See [subscribeWithClears].
  Stream<TopicMessage<T>> _subscribeTopic<T>(
    Topic<T> topic,
    Map<String, String> params, {
    void Function(Map<String, String> params)? onCleared,
  }) {
    final filter = _addPrefix(topic.pattern.filter(params));
    StreamSubscription<RawMessage>? incoming;
    late final StreamController<TopicMessage<T>> controller;

    // The last payload this stream delivered per topic, on connection
    // [seenOn]. A retained message equal to it is a copy: the broker sends
    // retained messages again on every subscribe that covers them (when
    // the client swaps one subscription for another), and the cache below
    // may already have given it.
    final lastDelivered = <String, List<int>>{};
    var seenOn = -1;

    // Every stream sees every incoming message, and keeps its own.
    void onMessage(RawMessage raw) {
      // Closed by close(), before its onCancel stopped this listener.
      if (controller.isClosed) return;
      final local = _removePrefix(raw.topic);
      if (local == null) return;
      final matched = topic.pattern.match(local);
      if (matched == null) return;
      for (final MapEntry(:key, :value) in params.entries) {
        if (matched[key] != value) return;
      }

      // An empty payload on a retained topic is the MQTT way to clear it
      // (a device removed, for example), not a bad message. Brokers send
      // it to current subscribers with retained = false, so check the
      // topic too.
      if (seenOn != _connection) {
        lastDelivered.clear();
        seenOn = _connection;
      }
      if (raw.payload.isEmpty && (raw.retained || topic.retained)) {
        _log(BedayaLogLevel.debug, 'cleared ${raw.topic} (empty payload)');
        lastDelivered.remove(raw.topic);
        onCleared?.call(matched);
        return;
      }
      if (raw.retained && _sameBytes(lastDelivered[raw.topic], raw.payload)) {
        return; // already delivered on this connection
      }

      final T value;
      try {
        value = topic.codec.decode(raw.payload);
      } on DecodeException catch (e) {
        _error(e);
        return;
      } catch (e) {
        _error(DecodeException('Codec failed on ${raw.topic}', e));
        return;
      }
      lastDelivered[raw.topic] = raw.payload;
      controller.add(
        TopicMessage(
          value,
          params: matched,
          topic: raw.topic,
          retained: raw.retained,
        ),
      );
    }

    controller = StreamController(
      onListen: () {
        if (_closed) {
          unawaited(controller.close());
          return;
        }
        _listenedStreams.add(controller);
        incoming = _transport.messages.listen(onMessage);
        _addListener(filter, topic.qos);
        // The retained messages the broker already sent for a filter that
        // covers this one: it won't send them again for this stream.
        // (Only while connected: the cache belongs to this connection.)
        final known = [
          if (_state is Connected)
            for (final m in _retained.values)
              if (topicMatchesFilter(filter, m.topic)) m,
        ];
        if (known.isNotEmpty) {
          scheduleMicrotask(() {
            if (incoming != null) known.forEach(onMessage);
          });
        }
      },
      onCancel: () {
        _listenedStreams.remove(controller);
        if (incoming == null) return Future<void>.value(); // never started
        cancelNow(incoming);
        incoming = null;
        _removeListener(filter);
        // A future of our own zone, so a caller can await its cancel()
        // under a fake clock (see cancelNow).
        return Future<void>.value();
      },
    );
    return controller.stream;
  }

  /// A stream started listening to [filter]. Subscribes at the broker if
  /// no current subscription covers it (or it needs a higher QoS) and
  /// we're connected; otherwise [_onConnected] does it later.
  void _addListener(String filter, Qos qos) {
    _registry.add(filter, qos);
    if (_state is Connected) {
      unawaited(_syncBroker(SubscriptionContext.newListener, report: true));
    }
  }

  /// Makes the broker's subscriptions match [SubscriptionRegistry.
  /// brokerFilters]: subscribes what is missing (or needs a higher QoS),
  /// then unsubscribes what is no longer needed. In that order, on one
  /// connection, so the broker never has a gap: it handles requests in
  /// the order they arrive. Completes once the broker has answered every
  /// new subscription.
  ///
  /// With [report], a failed subscribe goes to [errors]; without, it is
  /// thrown (the restore in [_onConnected] wants to know about a drop).
  Future<void> _syncBroker(SubscriptionContext context, {bool report = false}) {
    if (_state is! Connected) return Future.value();
    final wanted = _registry.brokerFilters(cannotCover: _refused);
    final answers = <Future<void>>[];
    for (final MapEntry(key: filter, value: qos) in wanted.entries) {
      final current = _brokerFilters[filter];
      if (current != null && current.index >= qos.index) continue;
      _brokerFilters[filter] = qos;
      final answer = _subscribe(filter, qos, context);
      answers.add(
        report
            ? answer.catchError(
                (Object e) => _reportError('subscribe', filter, e),
              )
            : answer,
      );
    }
    final unneeded = [
      for (final filter in _brokerFilters.keys)
        if (!wanted.containsKey(filter)) filter,
    ];
    for (final filter in unneeded) {
      _brokerFilters.remove(filter);
      _confirmations.remove(filter);
      if (_refused.remove(filter)) continue; // never subscribed
      _log(BedayaLogLevel.debug, 'unsubscribe $filter');
      _transport
          .unsubscribe(filter)
          .catchError((Object e) => _reportError('unsubscribe', filter, e));
    }
    if (unneeded.isNotEmpty) {
      // Nothing keeps these up to date any more.
      _retained.removeWhere(
        (topic, _) =>
            !_brokerFilters.keys.any((f) => topicMatchesFilter(f, topic)),
      );
    }
    return Future.wait(answers);
  }

  /// Subscribes and waits for the broker's answer. A refusal is reported
  /// on [errors] as a [SubscriptionException] and does not throw: the
  /// filter stays registered, so the next reconnect asks again. Anything
  /// else (the connection dropped) is thrown.
  ///
  /// The answer is also kept in [_confirmations] for commands. The request
  /// goes out, and the answer is kept, before the first `await`.
  Future<void> _subscribe(
    String filter,
    Qos qos,
    SubscriptionContext context,
  ) async {
    _log(BedayaLogLevel.debug, 'subscribe $filter (${qos.name})');
    final answer = _askBroker(filter, qos, context);
    _confirmations[filter] = answer;
    try {
      await answer;
    } on SubscriptionException catch (e) {
      _error(e);
      // It can't stand in for the filters under it: subscribe those one
      // by one (an ACL may allow `bedaya/a1/state` but not `bedaya/+/state`).
      if (_brokerFilters.containsKey(filter) && _state is Connected) {
        _refused.add(filter);
        await _syncBroker(context);
      }
    }
  }

  /// The transport's subscribe, with [context] added to a refusal.
  Future<void> _askBroker(
    String filter,
    Qos qos,
    SubscriptionContext context,
  ) async {
    try {
      await _transport.subscribe(filter, qos);
    } on SubscriptionException catch (e) {
      throw e.withContext(context);
    }
  }

  /// A stream stopped listening to [filter]. If it was the last one, the
  /// broker's subscriptions follow: it unsubscribes, or a narrower filter
  /// it was covering gets its own subscription.
  void _removeListener(String filter) {
    if (!_registry.remove(filter)) return;
    if (_state is Connected) {
      unawaited(_syncBroker(SubscriptionContext.newListener, report: true));
    }
  }

  /// Keeps [_retained] up to date with every incoming message.
  void _rememberRetained(RawMessage m) {
    if (m.payload.isEmpty) {
      _retained.remove(m.topic); // cleared
    } else if (m.retained) {
      _retained[m.topic] = m;
    } else if (_retained.containsKey(m.topic)) {
      // A live update of a retained topic: brokers forward it with
      // retained = false, but it is now what a new subscriber would get.
      _retained[m.topic] = RawMessage(
        m.topic,
        m.payload,
        qos: m.qos,
        retained: true,
      );
    }
  }

  // --------------------------------------------------------------------
  // Helpers
  // --------------------------------------------------------------------

  static bool _sameBytes(List<int>? a, List<int> b) {
    if (a == null || a.length != b.length) return false;
    for (var i = 0; i < a.length; i++) {
      if (a[i] != b[i]) return false;
    }
    return true;
  }

  void _reportError(String action, String filter, Object error) {
    _error(
      error is BedayaException
          ? error
          : ConnectionException('Could not $action "$filter"', error),
    );
  }

  /// Reports [e] on [errors], and in the trace.
  void _error(BedayaException e) {
    _log(BedayaLogLevel.warning, e.message, e.cause);
    _errors.add(e);
  }

  /// Sends a line to [ClientConfig.logger], if one is set.
  void _log(BedayaLogLevel level, String message, [Object? error]) =>
      config.logger?.call(BedayaLogRecord(level, message, error: error));

  /// The start of a payload as text, for the trace.
  static String _preview(List<int> payload) {
    final text = utf8.decode(payload, allowMalformed: true);
    return text.length <= 80 ? text : '${text.substring(0, 80)}…';
  }

  String _address() =>
      config.port == null ? config.host : '${config.host}:${config.port}';

  /// Topic, payload bytes, QoS and retained flag for [value] on [topic].
  RawMessage _encode<T>(Topic<T> topic, T value, Map<String, String> params) =>
      RawMessage(
        _addPrefix(topic.pattern.resolve(params)),
        topic.codec.encode(value),
        qos: topic.qos,
        retained: topic.retained,
      );

  /// `a1/telemetry` → `bedaya/a1/telemetry`.
  String _addPrefix(String topic) =>
      config.topicPrefix.isEmpty ? topic : '${config.topicPrefix}/$topic';

  /// `bedaya/a1/telemetry` → `a1/telemetry`, or `null` if the topic has
  /// another prefix.
  String? _removePrefix(String topic) {
    final prefix = config.topicPrefix;
    if (prefix.isEmpty) return topic;
    if (!topic.startsWith('$prefix/')) return null;
    return topic.substring(prefix.length + 1);
  }

  void _setState(MqttConnectionState state) {
    _state = state;
    _states.add(state);
  }

  static void _checkPrefix(String prefix) {
    if (prefix.isEmpty) return;
    checkTopicName(prefix);
    if (prefix.startsWith('/') || prefix.endsWith('/')) {
      throw ArgumentError('topicPrefix must not start or end with "/"');
    }
  }

  /// The connection settings from [config], checked.
  ///
  /// Throws an [ArgumentError] for certificates without TLS, or a client
  /// certificate without its key (or the other way round).
  static TransportOptions _transportOptions(ClientConfig config) {
    final hasCerts =
        config.caCertificate != null ||
        config.clientCertificate != null ||
        config.clientKey != null;
    if (hasCerts && !config.useTls) {
      throw ArgumentError('Certificates need useTls: true');
    }
    if ((config.clientCertificate == null) != (config.clientKey == null)) {
      throw ArgumentError('clientCertificate and clientKey go together');
    }
    return TransportOptions(
      host: config.host,
      port: config.port,
      clientId: config.clientId ?? _randomClientId(),
      username: config.username,
      password: config.password,
      useTls: config.useTls,
      useWebSocket: config.useWebSocket,
      webSocketPath: config.webSocketPath,
      keepAlive: config.keepAlive,
      caCertificate: config.caCertificate,
      clientCertificate: config.clientCertificate,
      clientKey: config.clientKey,
    );
  }

  /// `bedaya-` plus 12 random hex characters. Stays under the 23 characters
  /// that MQTT 3.1.1 brokers must accept.
  static String _randomClientId() {
    final random = Random.secure();
    final hex = List.generate(
      6,
      (_) => random.nextInt(256).toRadixString(16).padLeft(2, '0'),
    ).join();
    return 'bedaya-$hex';
  }

  /// Throws an [ArgumentError] if [id] can't be a topic level.
  static void _checkDeviceId(String id) =>
      BedayaTopics.status.pattern.resolve({'deviceId': id});
}

// ----------------------------------------------------------------------
// Package-internal hooks
// ----------------------------------------------------------------------
//
// Used by `DeviceRemote` (another library), and hidden from the public API
// by the `hide` in `lib/bedaya_mqtt.dart`.

/// Publishes a command with a [deadline], like [BedayaClient.publish], but
/// only once the broker has confirmed the subscription to [ackTopic]
/// (with [params]) on the current connection. Someone must already be
/// listening to that topic.
///
/// Throws the [SubscriptionException] if the broker refused it; the
/// command is then not sent.
Future<void> publishAfterSubscribed<T, A>(
  BedayaClient client,
  Topic<T> topic,
  T value, {
  required Topic<A> ackTopic,
  required Map<String, String> params,
  required DateTime deadline,
}) => client._publishBefore(
  client._encode(topic, value, params),
  deadline,
  afterSubscribed: client._addPrefix(ackTopic.pattern.filter(params)),
);

/// `client.subscribe(topic)`, plus [onCleared] when a retained message on
/// it is cleared (an empty payload), with the params of its topic. The
/// stream itself skips those, as always. For [DeviceRegistry].
Stream<TopicMessage<T>> subscribeWithClears<T>(
  BedayaClient client,
  Topic<T> topic, {
  required void Function(Map<String, String> params) onCleared,
}) => client._subscribeTopic(topic, const {}, onCleared: onCleared);

/// Runs [callback] when [client] is closed, before its streams close.
void onClientClose(BedayaClient client, Future<void> Function() callback) =>
    client._closeCallbacks.add(callback);

/// Cancels [subscription] without waiting for it. For subscriptions whose
/// cancel has nothing to wait for (every one inside this package).
///
/// Never `await` such a cancel: with nothing to clean up, `cancel()`
/// returns a future the SDK made once in the root zone, and its `await`
/// resumes through the root zone's microtask queue. Under a fake clock
/// (`fakeAsync`, Flutter's `testWidgets`) that queue is not run, so the
/// `await` never resumes and `close()` never completed.
void cancelNow(StreamSubscription<Object?>? subscription) {
  unawaited(subscription?.cancel());
}
