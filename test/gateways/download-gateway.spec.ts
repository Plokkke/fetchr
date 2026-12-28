import { DownloadGateway } from '@/gateways/protocols/download/service';
import { DownloadServerTopic, ProgressPayload } from '@/gateways/protocols/download/topics';
import { UploadService } from '@/gateways/protocols/upload/service';
import { DownloadEngine } from '@/services/download-engine';
import { DownloadEventEmitter } from '@/services/download-events';

const FLUSH_MS = 500;

const progressOf = (id: string): ProgressPayload => ({
  id,
  status: 'downloading',
  fileName: `${id}.mkv`,
  progress: 0.99,
  speed: 1,
  eta: 1,
  downloaded: 99,
});

describe('DownloadGateway broadcasts', () => {
  let events: DownloadEventEmitter;
  let gateway: DownloadGateway;
  let sent: [string, string][];

  beforeEach(() => {
    jest.useFakeTimers();
    sent = [];
    events = new DownloadEventEmitter();
    gateway = new DownloadGateway(<DownloadEngine>{}, events, <UploadService>{});
    gateway.transport = {
      broadcast: (topic, payload) => sent.push([topic, (<{ id: string }>payload).id]),
      unicast: () => undefined,
    };
  });

  afterEach(() => {
    gateway.onModuleDestroy();
    jest.useRealTimers();
  });

  it.each([
    DownloadServerTopic.Suspended,
    DownloadServerTopic.Resumed,
    DownloadServerTopic.Completed,
    DownloadServerTopic.Failed,
    DownloadServerTopic.Canceled,
  ])('sends the pending progress before %s, never after', (topic) => {
    events.emit(DownloadServerTopic.Progress, progressOf('a'));
    events.emit(topic, <never>{ id: 'a' });
    jest.advanceTimersByTime(FLUSH_MS * 2);

    expect(sent).toEqual([
      [DownloadServerTopic.Progress, 'a'],
      [topic, 'a'],
    ]);
  });

  it('keeps throttling the other downloads', () => {
    events.emit(DownloadServerTopic.Progress, progressOf('a'));
    events.emit(DownloadServerTopic.Progress, progressOf('b'));
    events.emit(DownloadServerTopic.Progress, progressOf('b'));
    events.emit(DownloadServerTopic.Completed, <never>{ id: 'a' });
    expect(sent).toHaveLength(2);

    jest.advanceTimersByTime(FLUSH_MS);
    expect(sent.slice(2)).toEqual([[DownloadServerTopic.Progress, 'b']]);
  });
});
