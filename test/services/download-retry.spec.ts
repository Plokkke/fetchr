import { OneFichierError } from '@/plugins/built-in/one-fichier.host';
import { HttpError } from '@/plugins/http-client';
import { IncompleteFileError, nextRetryDelay, RetryState } from '@/services/download-retry';

const DELAYS = [10, 20];
const coded = (code: string) => Object.assign(new Error(code), { code });
const fresh = (): RetryState => ({ attempts: 0, furthest: 0 });
const delayFor = (error: unknown, state = fresh(), downloaded = 0) =>
  nextRetryDelay(state, { downloaded }, error, DELAYS);

describe('nextRetryDelay', () => {
  it.each([
    ['a connection timeout', coded('UND_ERR_CONNECT_TIMEOUT')],
    ['a network error wrapped by fetch', new TypeError('terminated', { cause: coded('UND_ERR_SOCKET') })],
    ['a wrapped API error', new OneFichierError('API error', undefined, { cause: coded('ECONNRESET') })],
    ['a server error', new HttpError(503, '')],
    ['too many requests', new HttpError(429, '')],
    ['a truncated file', new IncompleteFileError(1, 2)],
  ])('retries %s', (_label, error) => {
    expect(delayFor(error)).toBe(10);
  });

  it.each([
    ['a missing file', new OneFichierError('File not found on 1fichier')],
    ['a client error', new HttpError(404, '')],
    ['a full disk', coded('ENOSPC')],
    ['something that is not an error', 'oops'],
  ])('gives up on %s', (_label, error) => {
    expect(delayFor(error)).toBeUndefined();
  });

  it('waits as long as the host asks', () => {
    expect(delayFor(new OneFichierError('Must wait', 5000))).toBe(5000);
  });

  it('waits longer each time, then gives up', () => {
    const state = fresh();
    const error = coded('ECONNRESET');

    expect([1, 2, 3].map(() => delayFor(error, state))).toEqual([10, 20, undefined]);
  });

  it('starts over only when the download went further than ever', () => {
    const state = fresh();
    const error = coded('ECONNRESET');

    expect([100, 100, 200, 150, 200].map((n) => delayFor(error, state, n))).toEqual([10, 20, 10, 20, undefined]);
  });
});
