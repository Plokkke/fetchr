import { HttpError } from '@/plugins/http-client';
import { DownloadingInfos } from '@/schemas/DownloadItem';

/** One automatic retry per entry, about 20 minutes in all: enough to ride out a host or network outage. */
export const RETRY_DELAYS_MS = [5_000, 15_000, 45_000, 135_000, 405_000, 600_000];

const TRANSIENT_HTTP_STATUSES = [408, 425, 429];
const TRANSIENT_CODES = new Set([
  'ECONNABORTED',
  'ECONNREFUSED',
  'ECONNRESET',
  'EAI_AGAIN',
  'EHOSTUNREACH',
  'ENETDOWN',
  'ENETUNREACH',
  'ENOTFOUND',
  'EPIPE',
  'ETIMEDOUT',
  'UND_ERR_BODY_TIMEOUT',
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_SOCKET',
]);

/** The host closed the stream early without an error. */
export class IncompleteFileError extends Error {
  constructor(received: number, expected: number) {
    super(`incomplete file: ${received} of ${expected} bytes`);
    this.name = 'IncompleteFileError';
  }
}

export type RetryState = {
  attempts: number;
  /** Most bytes ever held: only going further proves the host works and resets the attempts. */
  furthest: number;
  timer?: NodeJS.Timeout;
};

/** An error and everything it wraps, outermost first. */
function causesOf(error: unknown): Error[] {
  const causes: Error[] = [];
  for (let current = error; current instanceof Error && !causes.includes(current); current = current.cause) {
    causes.push(current);
  }
  return causes;
}

/** The wait a host asked for, when its error carries one. */
function requestedDelay(error: Error): number | undefined {
  const { retryAfterMs } = <{ retryAfterMs?: unknown }>error;
  return typeof retryAfterMs === 'number' ? retryAfterMs : undefined;
}

function isTransientCause(error: Error): boolean {
  if (error instanceof HttpError) {
    return error.status >= 500 || TRANSIENT_HTTP_STATUSES.includes(error.status);
  }
  return (
    error instanceof IncompleteFileError ||
    requestedDelay(error) !== undefined ||
    TRANSIENT_CODES.has((<NodeJS.ErrnoException>error).code ?? '')
  );
}

/** Whether the same request may well succeed later. */
export function isTransient(error: unknown): boolean {
  return causesOf(error).some(isTransientCause);
}

/** How long to wait before trying again, or `undefined` when it is pointless or was tried enough. */
export function nextRetryDelay(
  state: RetryState,
  infos: Pick<DownloadingInfos, 'downloaded'>,
  error: unknown,
  delays: readonly number[],
): number | undefined {
  if (!isTransient(error)) {
    return undefined;
  }
  if (infos.downloaded > state.furthest) {
    state.furthest = infos.downloaded;
    state.attempts = 0;
  }
  if (state.attempts >= delays.length) {
    return undefined;
  }
  const delay = delays[state.attempts];
  state.attempts += 1;
  return Math.max(delay, ...causesOf(error).map((cause) => requestedDelay(cause) ?? 0));
}
