import { Readable } from 'stream';
import { ReadableStream } from 'stream/web';

import { OpenedStream, OpenOptions } from '@/plugins/host-plugin';
import { httpFetch } from '@/plugins/http-client';

/** A compressed body would shift every byte offset and hide the real size. */
export const IDENTITY_ENCODING = { 'Accept-Encoding': 'identity' };

const CONTENT_RANGE = /^bytes (\d+)-\d+\/(\d+|\*)$/;

export function headerEtag(response: Response): string | null {
  return response.headers.get('etag') || null;
}

/**
 * Opens an HTTP body stream honouring `options.from` through a `Range` request.
 * `If-Range` makes a host whose file changed answer 200 with the whole body,
 * which is reported as `from: 0` so the caller restarts instead of appending.
 */
export async function openHttpStream(url: string, options: OpenOptions): Promise<OpenedStream> {
  const headers: Record<string, string> = { ...IDENTITY_ENCODING };
  if (options.from > 0) {
    headers.Range = `bytes=${options.from}-`;
    if (options.etag) {
      headers['If-Range'] = options.etag;
    }
  }

  const response = await httpFetch(url, { headers });
  if (!response.body || ![200, 206].includes(response.status)) {
    throw new Error(`host answered ${response.status} without a usable body`);
  }
  const stream = Readable.fromWeb(<ReadableStream>response.body);
  const etag = headerEtag(response);

  if (response.status === 200) {
    return { stream, from: 0, etag };
  }

  const match = CONTENT_RANGE.exec(response.headers.get('content-range') ?? '');
  const start = match ? Number(match[1]) : NaN;
  if (start !== options.from) {
    stream.destroy();
    throw new Error(`host answered 206 from offset ${match ? start : 'unknown'}, expected ${options.from}`);
  }
  return { stream, from: start, etag };
}
