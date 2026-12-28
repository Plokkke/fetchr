import * as crypto from 'node:crypto';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { Readable } from 'node:stream';

import { Logger } from '@nestjs/common';

import { DownloadServerTopic } from '@/gateways/protocols/download/topics';
import { OpenOptions } from '@/plugins/host-plugin';
import { PluginRegistry } from '@/plugins/plugin-registry';
import { DownloadStatus } from '@/schemas/DownloadItem';
import { DownloadEngine } from '@/services/download-engine';
import { DownloadEventEmitter } from '@/services/download-events';
import { partPathOf } from '@/services/resume';
import { PersistedItem, StateStore } from '@/services/state-store';

Logger.overrideLogger(false);
jest.setTimeout(5000);

const CHUNK = 1000;

/** A host serving `file-<n>` slowly until `release()` lets everything through. */
function buildHarness(sizes: number[], maxConcurrent: number, resolveDelays: number[] = []) {
  const contents = sizes.map((size) => crypto.randomBytes(size));
  const opened: string[] = [];
  let open = true;
  const wait = async () => {
    do {
      await new Promise((resolve) => setTimeout(resolve, 2));
    } while (!open);
  };
  async function* body(content: Buffer, from: number) {
    for (let offset = from; offset < content.length; offset += CHUNK) {
      yield content.subarray(offset, offset + CHUNK);
      await wait();
    }
  }
  const plugin = {
    name: 'fake',
    resolve: async ({ url }: { url: string }) => {
      const index = Number(url.split('-')[1]);
      await new Promise((resolve) => setTimeout(resolve, resolveDelays[index] ?? 0));
      return {
        infos: { fileName: `file-${index}`, size: sizes[index] },
        open: async ({ from }: OpenOptions) => {
          opened.push(`file-${index}`);
          return { stream: Readable.from(body(contents[index], from)), from };
        },
      };
    },
  };
  const stateStore = { setSource: jest.fn(), scheduleFlush: jest.fn(), flushNow: jest.fn(), load: jest.fn() };
  const downloadsPath = fs.mkdtempSync(path.join(os.tmpdir(), 'fetchr-queue-'));
  const events = new DownloadEventEmitter();
  const engine = new DownloadEngine(
    { findHostFor: () => plugin, findArchiveFor: () => undefined } as unknown as PluginRegistry,
    events,
    stateStore as unknown as StateStore,
    downloadsPath,
    maxConcurrent,
  );
  const pathOf = (index: number) => path.join(downloadsPath, `file-${index}`);
  return {
    engine,
    events,
    stateStore,
    contents,
    opened,
    pathOf,
    hold: () => (open = false),
    release: () => (open = true),
    add: (index: number) => engine.download({ url: `https://host.test/file-${index}` }),
    allCompleted: () => engine.list().every((d) => d.status === DownloadStatus.Completed),
    expectIntact: () => contents.forEach((c, i) => expect(fs.readFileSync(pathOf(i)).equals(c)).toBe(true)),
  };
}

function persisted(h: ReturnType<typeof buildHarness>, index: number, partial: number): PersistedItem {
  fs.writeFileSync(partPathOf(h.pathOf(index)), h.contents[index].subarray(0, partial));
  return {
    item: { url: `https://host.test/file-${index}` },
    filePath: h.pathOf(index),
    restartAttempts: 0,
    infos: {
      id: `id-${index}`,
      status: DownloadStatus.Suspended,
      fileName: `file-${index}`,
      filePaths: [],
      size: h.contents[index].length,
      downloaded: partial,
      progress: null,
      speed: 0,
      eta: null,
      error: null,
      source: 'fake',
      createdAt: new Date(0).toISOString(),
      downloadedAt: null,
      completedAt: null,
    },
  };
}

describe('DownloadEngine queue', () => {
  it('resumes what is almost done first after a restart, even when it resolves last', async () => {
    const h = buildHarness([9000, 20_000, 5000], 1, [0, 60, 20]);
    h.stateStore.load.mockResolvedValue([persisted(h, 0, 0), persisted(h, 1, 19_000), persisted(h, 2, 0)]);

    await h.engine.onApplicationBootstrap();
    await waitFor(h.allCompleted);

    expect(h.opened).toEqual(['file-1', 'file-2', 'file-0']);
    h.expectIntact();
  });

  it('gives a slot at once to a priority download and later resumes the one it replaced', async () => {
    const h = buildHarness([30_000, 40_000], 1);
    const running = await h.add(0);
    await waitFor(() => running.downloaded >= 5000);
    h.hold();
    const prio = await h.add(1);
    await waitFor(() => prio.status === DownloadStatus.Suspended);
    const updated = jest.fn();
    h.events.on(DownloadServerTopic.Updated, updated);

    expect(h.engine.setPriority(prio.id, true)).toMatchObject({ priority: true });

    expect(prio.status).toBe(DownloadStatus.Downloading);
    expect(running.status).toBe(DownloadStatus.Suspended);
    expect(running.progress).toBeGreaterThan(0);
    expect(updated).toHaveBeenCalledWith(expect.objectContaining({ id: prio.id, priority: true }));
    h.release();
    await waitFor(h.allCompleted);
    expect(h.opened).toEqual(['file-0', 'file-1', 'file-0']);
    h.expectIntact();
  });

  it('keeps files intact when priorities flip quickly', async () => {
    const h = buildHarness([60_000, 60_000], 1);
    const [a, b] = [await h.add(0), await h.add(1)];
    await waitFor(() => a.downloaded > 0 && b.status === DownloadStatus.Suspended);

    for (let i = 0; i < 12; i++) {
      h.engine.setPriority(a.id, i % 2 === 1);
      h.engine.setPriority(b.id, i % 2 === 0);
      const running = h.engine.list().filter((d) => d.status === DownloadStatus.Downloading);
      expect(running.map((d) => d.id)).toEqual([i % 2 === 0 ? b.id : a.id]);
      await new Promise((resolve) => setTimeout(resolve, i % 3));
    }

    await waitFor(h.allCompleted);
    h.expectIntact();
  });

  it('refuses a priority on an unknown or finished download', async () => {
    const h = buildHarness([10], 1);
    const infos = await h.add(0);
    await waitFor(h.allCompleted);

    expect(h.engine.setPriority(infos.id, true)).toBeUndefined();
    expect(h.engine.setPriority('missing', true)).toBeUndefined();
  });
});

async function waitFor(predicate: () => boolean, timeoutMs = 3000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error('waitFor timed out');
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}
