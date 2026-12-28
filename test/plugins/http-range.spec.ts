import { createServer, IncomingHttpHeaders, RequestListener, Server } from 'node:http';
import { AddressInfo } from 'node:net';
import { buffer } from 'node:stream/consumers';

import { openHttpStream } from '@/plugins/http-range';

// Real sockets: the unit default (16 ms) only fits in-memory tests.
jest.setTimeout(2000);

const BODY = Buffer.from('0123456789');

describe('openHttpStream', () => {
  let server: Server | undefined;
  let received: IncomingHttpHeaders;

  async function serve(listener: RequestListener): Promise<string> {
    server = createServer((req, res) => {
      received = req.headers;
      listener(req, res);
    });
    await new Promise<void>((resolve) => server?.listen(0, '127.0.0.1', resolve));
    return `http://127.0.0.1:${(<AddressInfo>server.address()).port}/f`;
  }

  afterEach(async () => {
    server?.closeAllConnections();
    await new Promise((resolve) => (server ? server.close(resolve) : resolve(undefined)));
    server = undefined;
  });

  it('streams the whole body without Range when starting from 0', async () => {
    const url = await serve((_req, res) => res.writeHead(200, { etag: '"e1"' }).end(BODY));

    const opened = await openHttpStream(url, { from: 0 });

    expect(opened).toMatchObject({ from: 0, etag: '"e1"' });
    expect(await buffer(opened.stream)).toEqual(BODY);
    expect(received.range).toBeUndefined();
    expect(received['accept-encoding']).toBe('identity');
  });

  it('asks for the offset with If-Range and honours a matching 206', async () => {
    const url = await serve((_req, res) =>
      res.writeHead(206, { 'content-range': 'bytes 4-9/10', etag: '"e1"' }).end(BODY.subarray(4)),
    );

    const opened = await openHttpStream(url, { from: 4, etag: '"e1"' });

    expect(opened.from).toBe(4);
    expect((await buffer(opened.stream)).toString()).toBe('456789');
    expect(received).toMatchObject({ range: 'bytes=4-', 'if-range': '"e1"' });
  });

  it('reports a full-body 200 as a restart from 0', async () => {
    const url = await serve((_req, res) => res.writeHead(200, { etag: '"e2"' }).end(BODY));

    const opened = await openHttpStream(url, { from: 4, etag: '"e1"' });

    expect(opened).toMatchObject({ from: 0, etag: '"e2"' });
    opened.stream.destroy();
  });

  it('refuses a 206 that starts elsewhere than requested', async () => {
    const url = await serve((_req, res) => res.writeHead(206, { 'content-range': 'bytes 0-9/10' }).end(BODY));

    await expect(openHttpStream(url, { from: 4 })).rejects.toThrow(/from offset 0, expected 4/);
  });

  it.each([204, 404, 416, 503])('rejects status %i', async (status) => {
    const url = await serve((_req, res) => res.writeHead(status).end());

    await expect(openHttpStream(url, { from: 0 })).rejects.toThrow(String(status));
  });

  it('follows redirects to the file', async () => {
    const url = await serve((req, res) =>
      req.url === '/f' ? res.writeHead(302, { location: '/real' }).end() : res.end(BODY),
    );

    expect(await buffer((await openHttpStream(url, { from: 0 })).stream)).toEqual(BODY);
  });

  it('closes the connection when the stream is destroyed', async () => {
    let closed: Promise<void> | undefined;
    const url = await serve((_req, res) => {
      closed = new Promise((resolve) => res.on('close', resolve));
      res.writeHead(200, { 'content-length': '1000000' }).write(BODY);
    });

    const opened = await openHttpStream(url, { from: 0 });
    opened.stream.destroy();

    await closed;
    expect(opened.stream.destroyed).toBe(true);
  });

  it('fails the stream when the host cuts the body short', async () => {
    const url = await serve((_req, res) => {
      res.writeHead(200, { 'content-length': '1000' }).write(BODY);
      setTimeout(() => res.destroy(), 20);
    });

    const opened = await openHttpStream(url, { from: 0 });

    await expect(buffer(opened.stream)).rejects.toThrow();
  });

  it('names the network failure', async () => {
    const url = await serve((_req, res) => res.end());
    await new Promise((resolve) => server?.close(resolve));
    server = undefined;

    await expect(openHttpStream(url, { from: 0 })).rejects.toThrow(/ECONNREFUSED/);
  });
});
