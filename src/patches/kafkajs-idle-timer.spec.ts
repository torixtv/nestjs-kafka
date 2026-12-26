import { EventEmitter } from 'events';
import { applyKafkajsIdleTimerPatch } from './kafkajs-idle-timer';

type Queue = {
  pending: unknown[];
  inflight: Map<number, unknown>;
  throttledUntil: number;
  throttleCheckTimeoutId: unknown;
  push(request: unknown): void;
  checkPendingRequests(): void;
  scheduleRequestTimeoutCheck(): void;
  maybeThrottle(ms: number): void;
  fulfillRequest(response: {
    correlationId: number;
    payload: unknown;
    size: number;
  }): void;
  rejectAll(error: Error): void;
  waitForPendingRequests(): Promise<void>;
  destroy(): void;
};
type QueueClass = new (options: Record<string, unknown>) => Queue;

const VERSION = '2.2.4';

/** A fresh, unpatched copy of the real kafkajs class (test/setup.ts only mocks the package root). */
function freshQueueClass(): QueueClass {
  let queueClass: QueueClass;
  jest.isolateModules(() => {
    queueClass = jest.requireActual('kafkajs/src/network/requestQueue');
  });
  return queueClass!;
}

const logger = {
  debug: jest.fn(),
  info: jest.fn(),
  warn: jest.fn(),
  error: jest.fn(),
};

function setup(patched: boolean, options: Record<string, unknown> = {}) {
  const RequestQueue = freshQueueClass();
  if (patched) {
    expect(
      applyKafkajsIdleTimerPatch({
        version: () => VERSION,
        requestQueue: () => RequestQueue,
      }),
    ).toEqual({ status: 'applied' });
  }
  const queue = new RequestQueue({
    maxInFlightRequests: null,
    requestTimeout: 30_000,
    enforceRequestTimeout: true,
    clientId: 'test',
    broker: 'broker:9092',
    logger,
    ...options,
  });
  const checks = jest.spyOn(queue, 'checkPendingRequests');
  const sent: Array<{ id: number; at: number }> = [];
  const resolved: number[] = [];
  const rejected: Array<{ id: number; error: Error }> = [];
  const push = (id: number, requestTimeout?: number) =>
    queue.push({
      entry: {
        correlationId: id,
        apiKey: 1,
        apiName: 'Fetch',
        apiVersion: 11,
        resolve: () => resolved.push(id),
        reject: (error: Error) => rejected.push({ id, error }),
      },
      expectResponse: true,
      requestTimeout,
      sendRequest: () => sent.push({ id, at: Date.now() }),
    });
  const answer = (id: number) =>
    queue.fulfillRequest({ correlationId: id, payload: null, size: 0 });
  return { queue, checks, push, answer, sent, resolved, rejected };
}

describe('kafkajs idle timer patch', () => {
  beforeEach(() => jest.useFakeTimers({ now: 1_000_000 }));
  afterEach(() => jest.useRealTimers());

  it('stops the idle 1 ms loop (which the unpatched library has)', () => {
    for (const patched of [false, true]) {
      const h = setup(patched);
      h.push(1);
      h.answer(1);
      h.checks.mockClear();
      jest.advanceTimersByTime(1_000);
      if (patched) {
        expect(h.checks).not.toHaveBeenCalled();
        expect(jest.getTimerCount()).toBe(0);
      } else {
        expect(h.checks.mock.calls.length).toBeGreaterThan(900);
      }
      h.queue.destroy();
    }
  });

  // Everything below must hold with and without the patch.
  describe.each([
    ['unpatched', false],
    ['patched', true],
  ])('%s queue', (_name, patched) => {
    it('holds requests while the broker throttles, then sends them in order', () => {
      const h = setup(patched);
      h.push(1);
      h.queue.maybeThrottle(500);
      h.answer(1);
      h.push(2);
      h.push(3);
      jest.advanceTimersByTime(499);
      expect(h.sent.map((s) => s.id)).toEqual([1]);
      jest.advanceTimersByTime(12);
      expect(h.sent.map((s) => s.id)).toEqual([1, 2, 3]);
      h.queue.destroy();
    });

    it('sends a request pushed long after an idle, throttled period', () => {
      const h = setup(patched);
      h.push(1);
      h.queue.maybeThrottle(5_000);
      h.answer(1);
      jest.advanceTimersByTime(4_000);
      h.push(2); // 1 s of throttling left
      jest.advanceTimersByTime(990);
      expect(h.sent.map((s) => s.id)).toEqual([1]);
      jest.advanceTimersByTime(25);
      expect(h.sent.map((s) => s.id)).toEqual([1, 2]);
      h.queue.destroy();
    });

    it('keeps waiting when the throttle is extended while requests are pending', () => {
      const h = setup(patched);
      h.queue.maybeThrottle(100);
      h.push(1);
      h.queue.maybeThrottle(300);
      jest.advanceTimersByTime(290);
      expect(h.sent).toEqual([]);
      jest.advanceTimersByTime(25);
      expect(h.sent.map((s) => s.id)).toEqual([1]);
      h.queue.destroy();
    });

    it('never has more than maxInFlightRequests on the wire, and drains the rest', () => {
      const h = setup(patched, { maxInFlightRequests: 2 });
      for (let id = 1; id <= 5; id++) h.push(id);
      jest.advanceTimersByTime(200);
      expect(h.sent.map((s) => s.id)).toEqual([1, 2]);
      h.answer(1);
      expect(h.sent.map((s) => s.id)).toEqual([1, 2, 3]);
      h.answer(2);
      h.answer(3);
      h.answer(4);
      h.answer(5);
      expect(h.sent.map((s) => s.id)).toEqual([1, 2, 3, 4, 5]);
      expect(h.resolved).toEqual([1, 2, 3, 4, 5]);
      expect(h.queue.inflight.size).toBe(0);
      h.queue.destroy();
    });

    it('times a request out, and sends the pending one behind it', () => {
      const h = setup(patched, {
        maxInFlightRequests: 1,
        requestTimeout: 1_000,
      });
      h.queue.scheduleRequestTimeoutCheck();
      h.push(1);
      h.push(2);
      jest.advanceTimersByTime(1_200);
      expect(h.rejected.map((r) => [r.id, r.error.name])).toEqual([
        [1, 'KafkaJSRequestTimeoutError'],
      ]);
      expect(h.sent.map((s) => s.id)).toEqual([1, 2]);
      h.queue.destroy();
    });

    it('rejects everything when the connection drops, then works again', () => {
      const h = setup(patched, { maxInFlightRequests: 1 });
      h.push(1);
      h.push(2);
      h.queue.rejectAll(new Error('Closed connection'));
      expect(h.rejected.map((r) => r.id)).toEqual([1, 2]);
      h.queue.destroy();
      h.queue.scheduleRequestTimeoutCheck(); // what Connection.connect() does
      h.push(3);
      h.push(4);
      h.answer(3);
      h.answer(4);
      expect(h.resolved).toEqual([3, 4]);
      h.queue.destroy();
      expect(jest.getTimerCount()).toBe(0);
    });

    it('waitForPendingRequests resolves once the last request is answered', async () => {
      const h = setup(patched, { maxInFlightRequests: 1 });
      h.push(1);
      h.push(2);
      const done = jest.fn();
      const wait = h.queue.waitForPendingRequests().then(done);
      h.answer(1);
      await Promise.resolve();
      expect(done).not.toHaveBeenCalled();
      h.answer(2);
      await wait;
      expect(done).toHaveBeenCalled();
      h.queue.destroy();
    });
  });

  describe('guards', () => {
    const real = () => freshQueueClass();

    it('leaves kafkajs alone when the version is not the known one', () => {
      const RequestQueue = real();
      const before = (RequestQueue.prototype as any)
        .scheduleCheckPendingRequests;
      expect(
        applyKafkajsIdleTimerPatch({
          version: () => '2.3.0',
          requestQueue: () => RequestQueue,
        }),
      ).toEqual({
        status: 'skipped',
        reason: expect.stringContaining('2.3.0'),
      });
      expect((RequestQueue.prototype as any).scheduleCheckPendingRequests).toBe(
        before,
      );
    });

    it('leaves kafkajs alone when the class source is not the known one', () => {
      class RequestQueue extends EventEmitter {
        pending: unknown[] = [];
        scheduleCheckPendingRequests() {}
      }
      const before = RequestQueue.prototype.scheduleCheckPendingRequests;
      expect(
        applyKafkajsIdleTimerPatch({
          version: () => VERSION,
          requestQueue: () => RequestQueue,
        }),
      ).toEqual({
        status: 'skipped',
        reason: expect.stringContaining('source'),
      });
      expect(RequestQueue.prototype.scheduleCheckPendingRequests).toBe(before);
    });

    it('leaves a method that something else already replaced', () => {
      const RequestQueue = real();
      const other = function () {};
      (RequestQueue.prototype as any).scheduleCheckPendingRequests = other;
      expect(
        applyKafkajsIdleTimerPatch({
          version: () => VERSION,
          requestQueue: () => RequestQueue,
        }),
      ).toEqual({
        status: 'skipped',
        reason: expect.stringContaining('replaced'),
      });
      expect((RequestQueue.prototype as any).scheduleCheckPendingRequests).toBe(
        other,
      );
    });

    it('never throws when kafkajs cannot be loaded', () => {
      expect(
        applyKafkajsIdleTimerPatch({
          version: () => VERSION,
          requestQueue: () => {
            throw new Error('Cannot find module');
          },
        }),
      ).toEqual({
        status: 'skipped',
        reason: expect.stringContaining('Cannot find module'),
      });
    });

    it('applies once, even when two copies of this package are loaded', () => {
      const RequestQueue = real();
      const target = {
        version: () => VERSION,
        requestQueue: () => RequestQueue,
      };
      expect(applyKafkajsIdleTimerPatch(target)).toEqual({ status: 'applied' });
      const once = (RequestQueue.prototype as any).scheduleCheckPendingRequests;
      expect(applyKafkajsIdleTimerPatch(target)).toEqual({ status: 'applied' });
      expect((RequestQueue.prototype as any).scheduleCheckPendingRequests).toBe(
        once,
      );
    });

    it('can be switched off with KAFKAJS_IDLE_TIMER_PATCH=off', () => {
      const RequestQueue = real();
      const before = (RequestQueue.prototype as any)
        .scheduleCheckPendingRequests;
      process.env.KAFKAJS_IDLE_TIMER_PATCH = 'off';
      try {
        expect(
          applyKafkajsIdleTimerPatch({
            version: () => VERSION,
            requestQueue: () => RequestQueue,
          }),
        ).toEqual({ status: 'disabled' });
      } finally {
        delete process.env.KAFKAJS_IDLE_TIMER_PATCH;
      }
      expect((RequestQueue.prototype as any).scheduleCheckPendingRequests).toBe(
        before,
      );
    });
  });

  it('logs one line per process: a warning when it was skipped', () => {
    jest.isolateModules(() => {
      const { Logger } = jest.requireActual('@nestjs/common');
      const warn = jest.spyOn(Logger.prototype, 'warn').mockImplementation();
      const { logKafkajsIdleTimerPatch } = jest.requireActual(
        './kafkajs-idle-timer',
      );
      logKafkajsIdleTimerPatch({
        status: 'skipped',
        reason: 'kafkajs is 2.3.0',
      });
      logKafkajsIdleTimerPatch({
        status: 'skipped',
        reason: 'kafkajs is 2.3.0',
      });
      expect(warn.mock.calls).toEqual([
        [
          'kafkajs idle timer fix not applied, kafkajs runs unchanged: kafkajs is 2.3.0',
        ],
      ]);
    });
  });

  it('is applied to the installed kafkajs by importing this package', () => {
    jest.isolateModules(() => {
      jest.requireActual('../index');
      const { kafkajsIdleTimerPatch } = jest.requireActual(
        './kafkajs-idle-timer',
      );
      expect(kafkajsIdleTimerPatch).toEqual({ status: 'applied' });
      const RequestQueue = jest.requireActual(
        'kafkajs/src/network/requestQueue',
      );
      const queue = new RequestQueue({ logger, isConnected: () => true });
      queue.checkPendingRequests();
      expect(queue.throttleCheckTimeoutId).toBeNull();
    });
  });
});
