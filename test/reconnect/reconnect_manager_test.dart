import 'dart:async';

import 'package:bedaya_mqtt/src/reconnect/backoff.dart';
import 'package:bedaya_mqtt/src/reconnect/reconnect_manager.dart';
import 'package:fake_async/fake_async.dart';
import 'package:test/test.dart';

void main() {
  const fast = ReconnectPolicy(
    initialDelay: Duration(milliseconds: 5),
    maxDelay: Duration(milliseconds: 20),
    jitter: 0,
  );

  /// A manager whose connect fails [failures] times, then works.
  ({ReconnectManager manager, List<String> log, Future<void> done}) build({
    ReconnectPolicy policy = fast,
    int failures = 0,
  }) {
    final log = <String>[];
    final done = Completer<void>();
    var calls = 0;
    final manager = ReconnectManager(
      policy: policy,
      connect: () async {
        calls++;
        if (calls <= failures) throw StateError('fail #$calls');
      },
      abandon: () async => log.add('abandon'),
      onRetryScheduled: (a, d) => log.add('retry $a in ${d.inMilliseconds}ms'),
      onReconnected: () {
        log.add('reconnected');
        done.complete();
      },
      onGaveUp: (e) {
        log.add('gave up: $e');
        done.complete();
      },
    );
    return (manager: manager, log: log, done: done.future);
  }

  test('retries with growing delays until it works', () async {
    final (:manager, :log, :done) = build(failures: 3);
    manager.start();
    await done;
    print('  ${log.join('\n  ')}');
    expect(log, [
      'retry 1 in 5ms',
      'retry 2 in 10ms',
      'retry 3 in 20ms',
      'retry 4 in 20ms',
      'reconnected',
    ]);
    expect(manager.isRunning, isFalse);
  });

  test('gives up after maxAttempts', () async {
    final (:manager, :log, :done) = build(
      policy: const ReconnectPolicy(
        initialDelay: Duration(milliseconds: 1),
        jitter: 0,
        maxAttempts: 2,
      ),
      failures: 99,
    );
    manager.start();
    await done;
    print('  ${log.join('\n  ')}');
    expect(log.last, startsWith('gave up: Bad state: fail #2'));
  });

  test('stop() cancels the pending retry', () async {
    final (:manager, :log, done: _) = build();
    manager.start();
    manager.stop();
    await Future<void>.delayed(const Duration(milliseconds: 30));
    expect(log, ['retry 1 in 5ms']);
  });

  test('a connect that finishes after stop() is abandoned', () async {
    final log = <String>[];
    final connecting = Completer<void>();
    final manager = ReconnectManager(
      policy: fast,
      connect: () => connecting.future,
      abandon: () async => log.add('abandon'),
      onRetryScheduled: (_, _) {},
      onReconnected: () => log.add('reconnected'),
      onGaveUp: (_) {},
    );
    manager.start();
    await Future<void>.delayed(const Duration(milliseconds: 10));
    manager.stop();
    connecting.complete();
    await pumpEventQueue();
    expect(log, ['abandon']);
  });

  test('retryNow() runs the waiting attempt at once, as the same attempt', () {
    fakeAsync((async) {
      const slow = ReconnectPolicy(
        initialDelay: Duration(seconds: 30),
        jitter: 0,
        maxAttempts: 2,
      );
      final (:manager, :log, done: _) = build(policy: slow, failures: 1);
      expect(manager.retryNow(), isFalse, reason: 'not running yet');

      manager.start();
      expect(manager.retryNow(), isTrue);
      expect(manager.retryNow(), isFalse, reason: 'already connecting');
      async.flushMicrotasks();
      print('  after retryNow at ${async.elapsed}: $log');
      // Attempt 1 ran now and failed; attempt 2 waits its normal delay.
      expect(log, ['retry 1 in 30000ms', 'retry 2 in 30000ms']);

      expect(manager.retryNow(), isTrue);
      async.flushMicrotasks();
      print('  after the 2nd retryNow: $log');
      expect(log.last, 'reconnected');
      expect(async.elapsed, Duration.zero);
      expect(manager.retryNow(), isFalse, reason: 'round over');
      expect(async.pendingTimers, isEmpty);
    });
  });

  test('a failed retryNow() attempt starts the backoff over', () {
    fakeAsync((async) {
      const policy = ReconnectPolicy(
        initialDelay: Duration(seconds: 1),
        maxDelay: Duration(seconds: 30),
        jitter: 0,
        maxAttempts: 6,
      );
      final (:manager, :log, done: _) = build(policy: policy, failures: 4);
      manager.start();
      // Attempts 1-3 fail on their own: waits of 1s, 2s, 4s.
      async.elapse(const Duration(seconds: 7));
      expect(log.last, 'retry 4 in 8000ms');

      // The app says the network is back, but attempt 4 fails too (the
      // phone is still switching networks): the next wait is 1s again,
      // not 16s.
      expect(manager.retryNow(), isTrue);
      async.flushMicrotasks();
      print('  ${log.join('\n  ')}');
      expect(log.last, 'retry 5 in 1000ms', reason: 'backoff starts over');

      async.elapse(const Duration(seconds: 1));
      expect(log.last, 'reconnected');
      // Attempt numbers kept counting toward maxAttempts.
      expect(log.where((l) => l.startsWith('retry')), hasLength(5));
    });
  });

  test('does nothing with ReconnectPolicy.never()', () {
    final (:manager, :log, done: _) = build(
      policy: const ReconnectPolicy.never(),
    );
    manager.start();
    expect(manager.isRunning, isFalse);
    expect(log, isEmpty);
  });
}
