import { createHash } from 'crypto';
import { Logger } from '@nestjs/common';

/**
 * kafkajs 2.2.4 keeps a timer running on every broker connection even when nothing waits to be
 * sent: RequestQueue.scheduleCheckPendingRequests() computes a negative delay, Node turns it into
 * 1 ms, and the check schedules itself again, forever. An idle service pays for up to 1,000 wake-ups
 * a second per connection.
 *
 * This skips scheduling when no request is pending. Nothing is lost: push() schedules a check
 * itself whenever it has to queue a request (broker throttling or maxInFlightRequests), and with a
 * request pending the original code runs unchanged.
 *
 * It touches a private class of a dependency, so it applies only to the exact version and source it
 * was written for, and otherwise leaves kafkajs as it is. Upstream reports: tulios/kafkajs#1556,
 * #1751 (no release since 2.2.4). Remove this file once kafkajs ships a fix.
 */
const KAFKAJS_VERSION = '2.2.4';
/** sha256 of RequestQueue.toString() in kafkajs 2.2.4. */
const REQUEST_QUEUE_SHA256 =
  'b36e8d8f00ec8b499241c04d0e631c384e22888f67c81abda7e0306a7de0f8cf';
/** Symbol.for, so a second copy of this package in the same process sees the first one's patch. */
const PATCHED = Symbol.for('@torixtv/nestjs-kafka:kafkajs-idle-timer');

export type KafkajsIdleTimerPatchOutcome =
  | { status: 'applied' }
  | { status: 'disabled' }
  | { status: 'skipped'; reason: string };

interface PatchTarget {
  version: () => string;
  requestQueue: () => any;
}

const installedKafkajs: PatchTarget = {
  version: () => require('kafkajs/package.json').version,
  requestQueue: () => require('kafkajs/src/network/requestQueue'),
};

export function applyKafkajsIdleTimerPatch(
  target: PatchTarget = installedKafkajs,
): KafkajsIdleTimerPatchOutcome {
  if (process.env.KAFKAJS_IDLE_TIMER_PATCH === 'off')
    return { status: 'disabled' };
  try {
    const version = target.version();
    if (version !== KAFKAJS_VERSION) {
      return {
        status: 'skipped',
        reason: `kafkajs is ${version}, expected ${KAFKAJS_VERSION}`,
      };
    }
    const requestQueue = target.requestQueue();
    const source = String(requestQueue);
    if (
      createHash('sha256').update(source).digest('hex') !== REQUEST_QUEUE_SHA256
    ) {
      return {
        status: 'skipped',
        reason: 'the RequestQueue source is not the expected one',
      };
    }
    const original = requestQueue.prototype.scheduleCheckPendingRequests;
    if (original[PATCHED]) return { status: 'applied' };
    if (!source.includes(String(original))) {
      return {
        status: 'skipped',
        reason: 'scheduleCheckPendingRequests was already replaced',
      };
    }
    const scheduleCheckPendingRequests = function (this: {
      pending: unknown[];
    }): void {
      if (this.pending.length > 0) original.call(this);
    };
    requestQueue.prototype.scheduleCheckPendingRequests = Object.assign(
      scheduleCheckPendingRequests,
      { [PATCHED]: true },
    );
    return { status: 'applied' };
  } catch (error) {
    return {
      status: 'skipped',
      reason: error instanceof Error ? error.message : String(error),
    };
  }
}

/** Runs when the package is imported, before any connection exists. */
export const kafkajsIdleTimerPatch = applyKafkajsIdleTimerPatch();

let logged = false;

/** One line per process. Called at application bootstrap, when the app's own logger is in place. */
export function logKafkajsIdleTimerPatch(
  outcome: KafkajsIdleTimerPatchOutcome = kafkajsIdleTimerPatch,
): void {
  if (logged) return;
  logged = true;
  const logger = new Logger('KafkajsIdleTimerPatch');
  if (outcome.status === 'skipped') {
    logger.warn(
      `kafkajs idle timer fix not applied, kafkajs runs unchanged: ${outcome.reason}`,
    );
  } else {
    logger.log(`kafkajs idle timer fix ${outcome.status}`);
  }
}
