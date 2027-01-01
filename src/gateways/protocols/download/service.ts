import { Injectable, Logger, OnModuleDestroy } from '@nestjs/common';

import { Gateway, HandlerMap, SubscriptionHandlerMap, Transport } from '@/gateways/protocols/gateway';
import { DownloadEngine } from '@/services/download-engine';
import { DownloadEventEmitter } from '@/services/download-events';
import { WsRequestContext } from '@/services/request-context';

import { UploadService } from '../upload/service';

import {
  DOWNLOAD_BROADCAST_TOPICS,
  DownloadClientEvent,
  DownloadClientTopic,
  DownloadServerTopic,
  ProgressPayload,
  downloadClientEventSchema,
} from './topics';

const PROGRESS_THROTTLE_MS = 500;

@Injectable()
export class DownloadGateway extends Gateway<DownloadClientEvent> implements OnModuleDestroy {
  protected readonly logger = new Logger(DownloadGateway.name);
  protected readonly eventSchema = downloadClientEventSchema;
  protected readonly eventHandlers: HandlerMap<DownloadClientEvent>;
  protected readonly subscriptionHandlers: SubscriptionHandlerMap;

  private readonly pendingProgress = new Map<string, ProgressPayload>();
  private progressTimer: ReturnType<typeof setInterval> | null = null;

  constructor(
    private readonly engine: DownloadEngine,
    private readonly events: DownloadEventEmitter,
    private readonly uploads: UploadService,
  ) {
    super();
    this.eventHandlers = {
      [DownloadClientTopic.Register]: (client, payload) => {
        const channel = this.uploads.channelFor(client);
        const ctx = new WsRequestContext(channel);
        return this.engine.download({ url: payload.url, metadata: payload.metadata }, ctx);
      },
      [DownloadClientTopic.Cancel]: (_client, payload) => {
        this.engine.cancel(payload.id);
      },
      [DownloadClientTopic.Remove]: (_client, payload) => {
        this.engine.remove(payload.id);
      },
      [DownloadClientTopic.Clear]: () => {
        this.engine.clearCompleted();
      },
      [DownloadClientTopic.Update]: (_client, payload) => {
        const updated = this.engine.updateMetadata(payload.id, payload.metadata);
        if (!updated) {
          throw new Error(`Download ${payload.id} is unknown or already completed`);
        }
        return updated;
      },
      [DownloadClientTopic.Suspend]: (_client, payload) => {
        const suspended = this.engine.suspend(payload.id);
        if (!suspended) {
          throw new Error(`Download ${payload.id} is unknown, finished, extracting or already paused`);
        }
        return suspended;
      },
      [DownloadClientTopic.Resume]: (_client, payload) => {
        const resumed = this.engine.resume(payload.id);
        if (!resumed) {
          throw new Error(`Download ${payload.id} is unknown or not paused`);
        }
        return resumed;
      },
      [DownloadClientTopic.Retry]: async (_client, payload) => {
        const retried = await this.engine.retry(payload.id);
        if (!retried) {
          throw new Error(`Download ${payload.id} is unknown, has not failed or its link was registered again`);
        }
        return retried;
      },
      [DownloadClientTopic.Prioritize]: (_client, payload) => {
        const updated = this.engine.setPriority(payload.id, payload.priority);
        if (!updated) {
          throw new Error(`Download ${payload.id} is unknown or already finished`);
        }
        return updated;
      },
    };
    this.subscriptionHandlers = {
      [DownloadServerTopic.List]: (client) => {
        this.transport.unicast(client, DownloadServerTopic.List, this.engine.list());
      },
    };
  }

  // JS quirk: when a subclass overrides `set`, the parent `get` is not
  // auto-inherited — it must be redeclared explicitly, otherwise `this.transport`
  // returns undefined on the instance.
  get transport(): Transport {
    return super.transport;
  }

  set transport(transport: Transport) {
    super.transport = transport;

    for (const topic of DOWNLOAD_BROADCAST_TOPICS) {
      if (topic === DownloadServerTopic.Progress) {
        continue;
      }
      this.events.on(topic, (p) => {
        // A throttled progress must never land after the event that supersedes it.
        this.flushProgressOf(p.id);
        this.transport.broadcast(topic, p);
      });
    }

    this.events.on(DownloadServerTopic.Progress, (p) => {
      this.pendingProgress.set(p.id, p);
    });

    this.progressTimer = setInterval(() => this.flushProgress(), PROGRESS_THROTTLE_MS);
  }

  onModuleDestroy(): void {
    if (this.progressTimer) {
      clearInterval(this.progressTimer);
      this.progressTimer = null;
    }
  }

  private flushProgress(): void {
    for (const id of [...this.pendingProgress.keys()]) {
      this.flushProgressOf(id);
    }
  }

  private flushProgressOf(id: string): void {
    const payload = this.pendingProgress.get(id);
    if (!payload) {
      return;
    }
    this.pendingProgress.delete(id);
    this.transport.broadcast(DownloadServerTopic.Progress, payload);
  }
}
