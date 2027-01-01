import { text } from 'node:stream/consumers';

import { Logger } from '@nestjs/common';

import { OneFichierError, OneFichierHostPlugin } from '@/plugins/built-in/one-fichier.host';

Logger.overrideLogger(false);

const HOST = '1fichier.com';
const SHARE_URL = `https://${HOST}/?abc123`;

/** Answers successive requests in order. */
function mockFetch(...answers: (Response | Error)[]): jest.SpyInstance {
  const spy = jest.spyOn(globalThis, 'fetch');
  for (const answer of answers) {
    if (answer instanceof Error) {
      spy.mockRejectedValueOnce(answer);
    } else {
      spy.mockResolvedValueOnce(answer);
    }
  }
  return spy;
}

const page = (html: string, status = 200): Response => new Response(html, { status });
const json = (body: unknown, status = 200): Response => page(JSON.stringify(body), status);

afterEach(() => jest.restoreAllMocks());

describe('OneFichierHostPlugin', () => {
  describe('canHandle', () => {
    const plugin = new OneFichierHostPlugin({ host: HOST });

    it.each([
      ['share link', SHARE_URL, true],
      ['direct mirror', `https://a-10.${HOST}/p123456`, true],
      ['other host', 'https://otherdomain.com/?abc123', false],
    ])('%s', (_label, url, expected) => {
      expect(plugin.canHandle(url)).toBe(expected);
    });
  });

  describe('premium mode', () => {
    const plugin = new OneFichierHostPlugin({ host: HOST, apiKey: 'key' });

    it('reads file infos from the API and opens the tokenised stream', async () => {
      const fetched = mockFetch(
        json({ filename: 'Movie.mkv', size: 42 }),
        json({ status: 'OK', url: 'https://cdn.test/movie' }),
        new Response('stream-body', { headers: { etag: '"e1"' } }),
      );

      const resolved = await plugin.resolve({ url: `${SHARE_URL}&af=99` });
      const opened = await resolved.open({ from: 0 });

      expect(resolved.infos).toEqual({ fileName: 'Movie.mkv', size: 42, checksum: null });
      expect(fetched).toHaveBeenNthCalledWith(
        1,
        `https://api.${HOST}/v1/file/info.cgi`,
        expect.objectContaining({
          method: 'POST',
          body: JSON.stringify({ url: SHARE_URL }),
          headers: expect.objectContaining({ Authorization: 'Bearer key' }),
        }),
      );
      expect(fetched).toHaveBeenNthCalledWith(3, 'https://cdn.test/movie', expect.anything());
      expect(opened).toMatchObject({ from: 0, etag: '"e1"' });
      expect(await text(opened.stream)).toBe('stream-body');
    });

    it('surfaces an access denial with a retry delay', async () => {
      mockFetch(json({ filename: 'Movie.mkv', size: null }), json({ message: 'Bad token' }, 403));

      const resolved = await plugin.resolve({ url: SHARE_URL });
      const error = await resolved.open({ from: 0 }).catch((e: unknown) => e);

      expect(error).toBeInstanceOf(OneFichierError);
      expect(error).toMatchObject({ message: expect.stringContaining('Bad token'), retryAfterMs: 15 * 60 * 1000 });
    });

    it('rejects a token response that is not OK', async () => {
      mockFetch(json({ filename: 'Movie.mkv', size: null }), json({ status: 'KO', message: 'Quota exceeded' }));

      const resolved = await plugin.resolve({ url: SHARE_URL });

      await expect(resolved.open({ from: 0 })).rejects.toThrow('Quota exceeded');
    });

    it('reports a network error instead of guessing the file from the share page', async () => {
      const cause = Object.assign(new Error('Connect Timeout Error'), { code: 'UND_ERR_CONNECT_TIMEOUT' });
      const fetched = mockFetch(new TypeError('fetch failed', { cause }));

      await expect(plugin.resolve({ url: SHARE_URL })).rejects.toThrow('Connect Timeout Error');
      expect(fetched).toHaveBeenCalledTimes(1);
    });

    it('falls back to the share page when the API gives no filename', async () => {
      mockFetch(json({}), page('<td style="font-weight:bold">Movie.mkv</td><td style="font-style:italic">1.5 GB</td>'));

      const resolved = await plugin.resolve({ url: SHARE_URL });

      expect(resolved.infos).toEqual({ fileName: 'Movie.mkv', size: Math.round(1.5 * 1024 ** 3) });
    });
  });

  describe('free mode', () => {
    const plugin = new OneFichierHostPlugin({ host: HOST });

    it('reports a missing file from the share page', async () => {
      mockFetch(page('<h1>File not found</h1>'));

      await expect(plugin.resolve({ url: SHARE_URL })).rejects.toThrow('File not found on 1fichier');
    });

    it('reports an IP lock with a one hour retry delay', async () => {
      mockFetch(page('IP Locked'));

      const error = await plugin.resolve({ url: SHARE_URL }).catch((e: unknown) => e);

      expect(error).toMatchObject({ retryAfterMs: 60 * 60 * 1000 });
    });

    it.each([
      [404, 'File not found on 1fichier', undefined],
      [503, '1fichier is under maintenance', 20 * 60 * 1000],
    ])('maps a %i on the download page', async (status, message, retryAfterMs) => {
      mockFetch(page('Movie.mkv'), page('', status));

      const resolved = await plugin.resolve({ url: SHARE_URL });
      const error = await resolved.open({ from: 0 }).catch((e: unknown) => e);

      expect(error).toBeInstanceOf(OneFichierError);
      expect(error).toMatchObject({ message, retryAfterMs });
    });
  });

  describe('direct mirror', () => {
    const plugin = new OneFichierHostPlugin({ host: HOST });

    it('takes name and size from a HEAD request and streams the url as-is', async () => {
      const url = `https://a-10.${HOST}/p123456`;
      const headers = { 'content-disposition': 'attachment; filename="Movie.mkv"', 'content-length': '1000' };
      const fetched = mockFetch(new Response(null, { headers }), page('stream-body'));

      const resolved = await plugin.resolve({ url });
      await resolved.open({ from: 0 });

      expect(resolved.infos).toEqual({ fileName: 'Movie.mkv', size: 1000, etag: null });
      expect(fetched).toHaveBeenNthCalledWith(1, url, expect.objectContaining({ method: 'HEAD' }));
      expect(fetched).toHaveBeenNthCalledWith(2, url, expect.anything());
    });

    it('falls back to the last path segment when HEAD fails', async () => {
      mockFetch(new Error('nope'));

      const resolved = await plugin.resolve({ url: `https://a-10.${HOST}/p123456` });

      expect(resolved.infos).toEqual({ fileName: 'p123456', size: null });
    });
  });
});
