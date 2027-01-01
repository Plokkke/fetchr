import * as fs from 'node:fs';
import * as fsp from 'node:fs/promises';
import * as path from 'node:path';
import { Readable } from 'stream';
import { pipeline } from 'stream/promises';

import { Injectable, Logger, OnApplicationBootstrap, OnModuleDestroy } from '@nestjs/common';
import { v4 as uuidv4 } from 'uuid';

import { DownloadServerTopic } from '@/gateways/protocols/download/topics';
import { ArchivePlugin } from '@/plugins/archive-plugin';
import { FileInfo, HostPlugin, ResolvedSource } from '@/plugins/host-plugin';
import { PluginRegistry } from '@/plugins/plugin-registry';
import { DownloadingInfos, DownloadItem, DownloadStatus } from '@/schemas/DownloadItem';
import { extractArchive } from '@/services/archive-extractor';
import { DownloadEventEmitter } from '@/services/download-events';
import { progressTracker, SpeedSample } from '@/services/download-progress';
import { remoteChanged, resetForRequeue } from '@/services/download-restore';
import { IncompleteFileError, nextRetryDelay, RETRY_DELAYS_MS, RetryState } from '@/services/download-retry';
import { nextMove } from '@/services/download-scheduler';
import { RequestContext } from '@/services/request-context';
import {
  adoptPartial,
  discardPartial,
  FRESH_START,
  openPartForWrite,
  OverlapVerifier,
  partPathOf,
  planResume,
  ResumeMismatchError,
  ResumePlan,
} from '@/services/resume';
import { LiveItem, PersistedItem, persistedToInfos, StateStore } from '@/services/state-store';
import { humanFileSize } from '@/utils';

const TERMINAL_STATUSES = [DownloadStatus.Completed, DownloadStatus.Failed];
const RESUMABLE_STATUSES = [
  DownloadStatus.Resolving,
  DownloadStatus.Suspended,
  DownloadStatus.Downloading,
  DownloadStatus.Extracting,
];
/** A restart only counts against these: a download still waiting for its slot cannot have caused it. */
const STARTED_STATUSES = [DownloadStatus.Downloading, DownloadStatus.Extracting];
const MAX_RESTART_ATTEMPTS = 3;
/** At boot, how long slots wait for every restored link so the queue order can apply. */
const RESTORE_GRACE_MS = 15_000;

type ActiveDownload = {
  item: DownloadItem;
  infos: DownloadingInfos;
  ctx?: RequestContext;
  resolved?: ResolvedSource;
  stream?: Readable;
  filePath: string;
  speedSamples: { current: SpeedSample[] };
  restartAttempts: number;
  retry: RetryState;
  /** Set after a failed resume so the next attempt discards the partial file. */
  freshStart?: boolean;
  /** Identifies the transfer owning the item; cleared when it is suspended or done. */
  attempt?: symbol;
  /** Settles once the latest transfer no longer touches the partial file. */
  transfer?: Promise<void>;
};

@Injectable()
export class DownloadEngine implements OnApplicationBootstrap, OnModuleDestroy {
  private readonly logger = new Logger(DownloadEngine.name);
  private items: ActiveDownload[] = [];
  private shuttingDown = false;
  private restoring = false;

  constructor(
    private readonly registry: PluginRegistry,
    private readonly eventEmitter: DownloadEventEmitter,
    private readonly stateStore: StateStore,
    private readonly downloadsPath: string,
    private readonly maxConcurrent: number,
    private readonly retryDelays: readonly number[] = RETRY_DELAYS_MS,
  ) {
    fs.mkdirSync(this.downloadsPath, { recursive: true });
    this.stateStore.setSource(() => this.snapshot());
  }

  async onApplicationBootstrap(): Promise<void> {
    const persisted = await this.stateStore.load();
    if (persisted.length === 0) {
      return;
    }
    for (const p of persisted) {
      this.items.push(await this.restore(p));
    }
    await this.stateStore.flushNow();
    void this.startRestored();
  }

  /** Without this wait, the first link to resolve would take a slot whatever its rank. */
  private async startRestored(): Promise<void> {
    this.restoring = true;
    let timer: NodeJS.Timeout | undefined;
    const grace = new Promise<void>((resolve) => {
      timer = setTimeout(resolve, RESTORE_GRACE_MS);
    });
    await Promise.race([Promise.all(this.tickResolves()), grace]);
    clearTimeout(timer);
    this.restoring = false;
    this.tickDownloads();
  }

  /**
   * Non-terminal items are re-queued with their partial file kept on disk, so
   * the next stream resumes from it once the source has been resolved again.
   */
  private async restore(p: PersistedItem): Promise<ActiveDownload> {
    const infos = persistedToInfos(p.infos);
    const active: ActiveDownload = {
      item: { url: p.item.url, metadata: p.item.metadata } as DownloadItem,
      infos,
      filePath: p.filePath,
      speedSamples: { current: [] },
      restartAttempts: p.restartAttempts ?? 0,
      retry: { attempts: 0, furthest: 0 },
    };
    if (TERMINAL_STATUSES.includes(infos.status)) {
      return active;
    }

    if (STARTED_STATUSES.includes(infos.status)) {
      active.restartAttempts += 1;
    }
    if (active.restartAttempts > MAX_RESTART_ATTEMPTS) {
      await this.cleanupArtifacts(p.filePath, infos.fileName);
      this.fail(active, `too many restart-retries (${active.restartAttempts})`, false);
      return active;
    }

    await this.requeue(active);
    this.logger.log(
      `Re-queued ${p.item.url} (restart attempt ${active.restartAttempts}/${MAX_RESTART_ATTEMPTS}, ${infos.downloaded} bytes on disk)`,
    );
    return active;
  }

  /** Back to the queue, keeping the partial file so the next transfer resumes from it. */
  private async requeue({ infos, filePath }: ActiveDownload): Promise<void> {
    await this.cleanupExtraction(infos.fileName);
    resetForRequeue(infos, filePath ? await adoptPartial(filePath) : 0);
  }

  async onModuleDestroy(): Promise<void> {
    this.shuttingDown = true;
    for (const active of this.items) {
      clearTimeout(active.retry.timer);
      if (!RESUMABLE_STATUSES.includes(active.infos.status)) {
        continue;
      }
      try {
        active.stream?.destroy();
      } catch {
        /* ignore */
      }
      active.stream = undefined;
      try {
        await active.resolved?.close?.();
      } catch {
        /* ignore */
      }
      active.resolved = undefined;
    }
    await this.stateStore.flushNow();
  }

  list(): DownloadingInfos[] {
    return this.items.map((item) => item.infos);
  }

  get(id: string): DownloadingInfos | undefined {
    return this.items.find((item) => item.infos.id === id)?.infos;
  }

  remove(id: string): void {
    const item = this.items.find((d) => d.infos.id === id);
    if (!item) {
      return;
    }

    this.items = this.items.filter((d) => d.infos.id !== id);
    this.forget(item);
    this.stateStore.scheduleFlush();
  }

  /**
   * Replaces the metadata of a download that has not completed yet, so the
   * `completed` event carries what the consumer decided after registration.
   */
  updateMetadata(id: string, metadata: Record<string, string>): DownloadingInfos | undefined {
    const item = this.items.find((d) => d.infos.id === id);
    if (!item || item.infos.status === DownloadStatus.Completed) {
      return undefined;
    }

    item.item.metadata = metadata;
    item.infos.metadata = metadata;
    this.logger.log(
      `Metadata replaced on ${item.infos.fileName || item.item.url}: ${Object.keys(metadata).join(', ') || '(empty)'}`,
    );
    this.eventEmitter.emit(DownloadServerTopic.Updated, { id, metadata });
    this.stateStore.scheduleFlush();
    return item.infos;
  }

  clearCompleted(): number {
    const toRemove = this.items.filter((d) => TERMINAL_STATUSES.includes(d.infos.status));
    this.items = this.items.filter((d) => !toRemove.includes(d));
    toRemove.forEach((item) => this.forget(item));

    this.logger.log(`Cleared ${toRemove.length} completed/failed downloads`);
    if (toRemove.length > 0) {
      this.stateStore.scheduleFlush();
    }
    return toRemove.length;
  }

  private forget(item: ActiveDownload): void {
    clearTimeout(item.retry.timer);
    if (item.infos.status === DownloadStatus.Failed) {
      this.discardUnsharedPartial(item);
    }
    this.eventEmitter.emit(DownloadServerTopic.Removed, { id: item.infos.id, metadata: item.infos.metadata });
  }

  /** The same link registered again after a failure writes to the same file: it must survive the old entry. */
  private discardUnsharedPartial({ item, filePath }: ActiveDownload): void {
    if (filePath && !this.items.some((other) => other.item.url === item.url || other.filePath === filePath)) {
      discardPartial(filePath);
    }
  }

  cancel(id: string): void {
    const item = this.items.find((d) => d.infos.id === id);
    if (!item || item.infos.status === DownloadStatus.Completed) {
      return;
    }

    clearTimeout(item.retry.timer);
    item.stream?.destroy();
    void item.resolved?.close?.().catch(() => {});
    this.items = this.items.filter((d) => d.infos.id !== id);
    this.discardUnsharedPartial(item);

    this.logger.log(`Download ${item.infos.fileName} cancelled`);
    this.eventEmitter.emit(DownloadServerTopic.Canceled, { id, metadata: item.infos.metadata });
    this.stateStore.scheduleFlush();
    this.dequeue();
  }

  /** Pauses a download; its partial file stays on disk and is resumed by `resume`. */
  suspend(id: string): DownloadingInfos | undefined {
    const item = this.items.find((d) => d.infos.id === id);
    if (!item || item.infos.paused || ![...RESUMABLE_STATUSES, DownloadStatus.Queued].includes(item.infos.status)) {
      return undefined;
    }
    if (item.infos.status === DownloadStatus.Extracting) {
      return undefined;
    }

    item.infos.paused = true;
    if (item.infos.status === DownloadStatus.Downloading) {
      this.logger.log(`Suspending ${item.infos.fileName}`);
      this.releaseSlot(item);
      this.dequeue();
    }
    this.stateStore.scheduleFlush();
    return item.infos;
  }

  private releaseSlot(item: ActiveDownload): void {
    const stream = item.stream;
    this.markSuspended(item);
    stream?.destroy();
  }

  /** Takes effect at once: a priority download may replace a running one that is not. */
  setPriority(id: string, priority: boolean): DownloadingInfos | undefined {
    const item = this.items.find((d) => d.infos.id === id);
    if (!item || TERMINAL_STATUSES.includes(item.infos.status)) {
      return undefined;
    }

    item.infos.priority = priority;
    this.logger.log(`Priority ${priority ? 'set on' : 'removed from'} ${item.infos.fileName || item.item.url}`);
    this.eventEmitter.emit(DownloadServerTopic.Updated, { id, metadata: item.infos.metadata, priority });
    this.stateStore.scheduleFlush();
    this.dequeue();
    return item.infos;
  }

  resume(id: string): DownloadingInfos | undefined {
    const item = this.items.find((d) => d.infos.id === id);
    if (!item?.infos.paused) {
      return undefined;
    }

    item.infos.paused = false;
    this.logger.log(`Resuming ${item.infos.fileName || item.item.url}`);
    if (item.infos.status === DownloadStatus.Suspended) {
      this.eventEmitter.emit(DownloadServerTopic.Resumed, this.lifecyclePayload(item));
    }
    this.stateStore.scheduleFlush();
    this.dequeue();
    return item.infos;
  }

  /** Tries a failed download again from its partial file, or skips the wait before an automatic retry. */
  async retry(id: string): Promise<DownloadingInfos | undefined> {
    const item = this.items.find((d) => d.infos.id === id);
    if (item?.infos.retryAt) {
      this.endRetryWait(item);
      return item.infos;
    }
    if (item?.infos.status !== DownloadStatus.Failed || this.isRegisteredAgain(item)) {
      return undefined;
    }

    this.logger.log(`Retrying ${item.infos.fileName || item.item.url}`);
    // Neither failed nor queued until its partial is measured: nothing else may pick it up.
    item.infos.status = DownloadStatus.Resolving;
    item.restartAttempts = 0;
    item.retry = { attempts: 0, furthest: 0 };
    await this.requeue(item);
    if (!this.items.includes(item)) {
      return undefined;
    }
    this.eventEmitter.emit(DownloadServerTopic.Resumed, this.lifecyclePayload(item));
    this.tickResolves();
    return item.infos;
  }

  private isRegisteredAgain(failed: ActiveDownload): boolean {
    return this.items.some((d) => d.item.url === failed.item.url && d.infos.status !== DownloadStatus.Failed);
  }

  async resolve(url: string): Promise<FileInfo> {
    const plugin = this.registry.findHostFor(url);
    if (!plugin) {
      throw new Error(`No plugin found for URL: ${url}`);
    }

    const resolved = await plugin.resolve({ url });
    void resolved.close?.().catch(() => {});
    return resolved.infos;
  }

  async download(item: DownloadItem, ctx?: RequestContext): Promise<DownloadingInfos> {
    const duplicate = this.items.find((d) => d.item.url === item.url && d.infos.status !== DownloadStatus.Failed);
    if (duplicate) {
      this.logger.log(`Already registered, returning existing item for ${item.url}`);
      return duplicate.infos;
    }

    const plugin = this.registry.findHostFor(item.url);
    if (!plugin) {
      throw new Error(`No plugin found for URL: ${item.url}`);
    }

    const active = this.createItem(item, plugin);
    active.ctx = ctx;
    this.items.push(active);
    this.stateStore.scheduleFlush();

    this.eventEmitter.emit(DownloadServerTopic.Registered, active.infos);

    this.tickResolves();

    return active.infos;
  }

  private createItem(item: DownloadItem, plugin: HostPlugin): ActiveDownload {
    return {
      item,
      infos: {
        id: uuidv4(),
        status: DownloadStatus.Queued,
        fileName: '',
        filePaths: [],
        size: null,
        downloaded: 0,
        progress: null,
        speed: 0,
        eta: null,
        error: null,
        source: plugin.name,
        metadata: item.metadata,
        createdAt: new Date(),
        downloadedAt: null,
        completedAt: null,
      },
      filePath: '',
      speedSamples: { current: [] },
      restartAttempts: 0,
      retry: { attempts: 0, furthest: 0 },
    };
  }

  private async resolveItem(active: ActiveDownload, plugin: HostPlugin): Promise<void> {
    active.infos.status = DownloadStatus.Resolving;
    this.stateStore.scheduleFlush();
    this.emitProgress(active);

    try {
      const resolved = await plugin.resolve(active.item, active.ctx);

      if (!this.items.includes(active)) {
        await resolved.close?.().catch(() => {});
        return;
      }

      await this.adoptResolved(active, resolved);
      this.markSuspended(active);
      this.tickDownloads();
    } catch (error) {
      if (!this.items.includes(active)) {
        return;
      }
      this.retryOrFail(active, 'Resolve', error);
    }
  }

  /** Records what the host reports; a partial of a file that changed remotely is dropped. */
  private async adoptResolved(active: ActiveDownload, resolved: ResolvedSource): Promise<void> {
    if (active.filePath && remoteChanged(active.infos, resolved.infos)) {
      this.logger.warn(`Remote file changed for ${active.item.url}, discarding partial ${active.infos.fileName}`);
      discardPartial(active.filePath);
      active.infos.downloaded = 0;
      active.infos.progress = null;
    }

    active.resolved = resolved;
    active.infos.fileName = resolved.infos.fileName;
    active.infos.size = resolved.infos.size;
    active.infos.etag = resolved.infos.etag ?? active.infos.etag;
    active.infos.checksum = resolved.infos.checksum ?? active.infos.checksum;
    active.filePath = path.join(this.downloadsPath, resolved.infos.fileName);
  }

  private markSuspended(active: ActiveDownload): void {
    active.infos.status = DownloadStatus.Suspended;
    active.infos.speed = 0;
    active.infos.eta = null;
    active.stream = undefined;
    active.attempt = undefined;
    this.stateStore.scheduleFlush();
    this.emitProgress(active);
    this.eventEmitter.emit(DownloadServerTopic.Suspended, this.lifecyclePayload(active));
  }

  private lifecyclePayload(active: ActiveDownload) {
    return {
      id: active.infos.id,
      status: active.infos.status,
      fileName: active.infos.fileName,
      size: active.infos.size,
      metadata: active.infos.metadata,
    };
  }

  /** Takes the slot at once, but waits for a previous transfer to let go of the partial file. */
  private startTransfer(active: ActiveDownload): void {
    const attempt = Symbol('transfer');
    active.attempt = attempt;
    active.infos.status = DownloadStatus.Downloading;
    this.stateStore.scheduleFlush();
    const previous = active.transfer ?? Promise.resolve();
    active.transfer = previous.catch(() => {}).then(() => this.runTransfer(active, attempt));
  }

  private owns(active: ActiveDownload, attempt: symbol): boolean {
    return !this.shuttingDown && active.attempt === attempt && this.items.includes(active);
  }

  private async runTransfer(active: ActiveDownload, attempt: symbol): Promise<void> {
    if (!this.owns(active, attempt)) {
      return;
    }
    if (!active.resolved) {
      this.fail(active, `Cannot start download for ${active.item.url}: not resolved`);
      return;
    }

    try {
      const plan = active.freshStart ? FRESH_START : await this.prepareResume(active);
      active.freshStart = false;

      const opened = await active.resolved.open({ from: plan.from, etag: active.infos.etag });
      if (!this.owns(active, attempt)) {
        opened.stream.destroy();
        return;
      }
      active.stream = opened.stream;
      active.infos.etag = opened.etag ?? active.infos.etag;

      const effective = opened.from === plan.from ? plan : FRESH_START;
      if (effective !== plan) {
        this.logger.warn(`Host served ${active.infos.fileName} from 0 instead of ${plan.from}, restarting`);
      }
      this.logStart(active, effective);

      await this.pipeToFile(active, opened.stream, effective);
    } catch (error) {
      await this.handleStreamFailure(active, attempt, error);
    }
  }

  private async prepareResume(active: ActiveDownload): Promise<ResumePlan> {
    await adoptPartial(active.filePath);
    return planResume(partPathOf(active.filePath), active.infos.size);
  }

  private logStart(active: ActiveDownload, plan: ResumePlan): void {
    const { value, unit } = active.infos.size ? humanFileSize(active.infos.size) : { value: NaN, unit: '' };
    const resume =
      plan.partialSize > 0 ? `, resuming at ${plan.partialSize} (verifying ${plan.expectedTail.length})` : '';
    this.logger.log(`Downloading ${active.infos.fileName} (${value}${unit}${resume})`);
  }

  /** A failure only counts if it comes from the transfer still owning the item: a cancelled, suspended or superseded one is ignored. */
  private async handleStreamFailure(active: ActiveDownload, attempt: symbol, error: unknown): Promise<void> {
    if (!this.owns(active, attempt)) {
      return;
    }
    if (error instanceof ResumeMismatchError && !active.freshStart) {
      this.logger.warn(`Resume rejected for ${active.infos.fileName}: ${error.message}. Restarting from 0`);
      active.freshStart = true;
      discardPartial(active.filePath);
      await this.runTransfer(active, attempt);
      return;
    }
    this.retryOrFail(active, 'Download', error);
  }

  private retryOrFail(active: ActiveDownload, step: 'Resolve' | 'Download', error: unknown): void {
    const message = `${step} failed for ${active.item.url}: ${error instanceof Error ? error.message : error}`;
    const delay =
      active.resolved?.resumable === false
        ? undefined
        : nextRetryDelay(active.retry, active.infos, error, this.retryDelays);
    if (delay === undefined) {
      this.fail(active, message);
      return;
    }

    this.logger.warn(
      `${message}. Retry ${active.retry.attempts}/${this.retryDelays.length} in ${Math.round(delay / 1000)}s`,
    );
    active.infos.error = message;
    active.infos.retryAt = new Date(Date.now() + delay);
    active.retry.timer = setTimeout(() => this.endRetryWait(active), delay);
    if (active.resolved) {
      this.markSuspended(active);
    } else {
      active.infos.status = DownloadStatus.Queued;
      this.stateStore.scheduleFlush();
      this.emitProgress(active);
    }
    this.dequeue();
  }

  private endRetryWait(active: ActiveDownload): void {
    clearTimeout(active.retry.timer);
    active.infos.retryAt = null;
    active.infos.error = null;
    this.emitProgress(active);
    this.dequeue();
  }

  private async pipeToFile(active: ActiveDownload, stream: Readable, plan: ResumePlan): Promise<void> {
    active.infos.downloaded = plan.partialSize;
    active.infos.progress = active.infos.size ? plan.partialSize / active.infos.size : null;
    this.emitProgress(active);

    const partPath = partPathOf(active.filePath);
    await pipeline(
      stream,
      new OverlapVerifier(plan.expectedTail),
      progressTracker(active.infos, active.speedSamples, () => this.onBytesReceived(active)),
      openPartForWrite(partPath, plan),
    );

    if (active.infos.size !== null && active.infos.downloaded !== active.infos.size) {
      throw new IncompleteFileError(active.infos.downloaded, active.infos.size);
    }
    await fsp.rename(partPath, active.filePath);

    active.infos.speed = 0;
    active.infos.eta = null;
    active.infos.progress = 1;
    active.infos.downloadedAt = new Date();

    const archivePlugin = this.registry.findArchiveFor(active.filePath);
    if (archivePlugin) {
      await this.handleExtraction(active, archivePlugin);
    } else {
      active.infos.filePaths = [active.filePath];
      await this.complete(active);
    }
  }

  private async handleExtraction(active: ActiveDownload, archivePlugin: ArchivePlugin): Promise<void> {
    active.infos.status = DownloadStatus.Extracting;
    active.infos.progress = null;
    active.infos.speed = 0;
    active.infos.eta = null;
    this.stateStore.scheduleFlush();
    this.emitProgress(active);
    this.logger.log(`Extracting with ${archivePlugin.name}: ${active.infos.fileName}`);

    try {
      const filePaths = await extractArchive(
        archivePlugin,
        active.filePath,
        this.extractionDir(active.infos.fileName),
        (ratio) => {
          active.infos.progress = ratio;
          this.emitProgress(active);
        },
      );
      fs.unlinkSync(active.filePath);
      active.infos.filePaths = filePaths;
      await this.complete(active);
    } catch (error) {
      this.fail(active, `Extraction failed: ${error instanceof Error ? error.message : error}`);
    }
  }

  /** Only bytes missing from the partial get here: the restart limit targets downloads that never advance. */
  private onBytesReceived(active: ActiveDownload): void {
    if (active.restartAttempts > 0) {
      active.restartAttempts = 0;
      this.stateStore.scheduleFlush();
    }
    this.emitProgress(active);
  }

  private emitProgress(active: ActiveDownload): void {
    this.eventEmitter.emit(DownloadServerTopic.Progress, {
      id: active.infos.id,
      status: active.infos.status,
      fileName: active.infos.fileName,
      progress: active.infos.progress,
      speed: active.infos.speed,
      eta: active.infos.eta,
      downloaded: active.infos.downloaded,
      error: active.infos.error,
      retryAt: active.infos.retryAt ?? null,
      metadata: active.infos.metadata,
    });
  }

  private fail(active: ActiveDownload, error: string, dequeue = true): void {
    active.infos.status = DownloadStatus.Failed;
    active.infos.error = error;
    active.infos.speed = 0;
    active.infos.eta = null;
    void active.resolved?.close?.().catch(() => {});
    active.resolved = undefined;
    active.stream = undefined;
    this.logger.error(error);

    this.eventEmitter.emit(DownloadServerTopic.Failed, {
      id: active.infos.id,
      fileName: active.infos.fileName,
      error: active.infos.error,
      source: active.infos.source,
      metadata: active.infos.metadata,
    });

    if (dequeue) {
      void this.stateStore.flushNow();
      this.dequeue();
    }
  }

  private async complete(active: ActiveDownload): Promise<void> {
    active.infos.status = DownloadStatus.Completed;
    active.infos.progress = 1;
    active.infos.completedAt = new Date();
    active.attempt = undefined;
    void active.resolved?.close?.().catch(() => {});
    active.resolved = undefined;
    active.stream = undefined;
    this.logger.log(`Completed: ${active.infos.fileName} (${active.infos.filePaths.length} file(s))`);

    await this.stateStore.flushNow();

    this.eventEmitter.emit(DownloadServerTopic.Completed, {
      id: active.infos.id,
      fileName: active.infos.fileName,
      filePaths: active.infos.filePaths,
      size: active.infos.size,
      source: active.infos.source,
      metadata: active.infos.metadata,
      downloadedAt: active.infos.downloadedAt,
      completedAt: active.infos.completedAt,
    });

    this.dequeue();
  }

  private dequeue(): void {
    this.tickDownloads();
    this.tickResolves();
  }

  private tickResolves(): Promise<void>[] {
    if (this.shuttingDown) {
      return [];
    }
    const resolves: Promise<void>[] = [];
    for (const item of this.items) {
      if (item.infos.status !== DownloadStatus.Queued || item.infos.retryAt) {
        continue;
      }
      const plugin = this.registry.findHostFor(item.item.url);
      if (!plugin) {
        this.fail(item, `No plugin found for URL: ${item.item.url}`);
        continue;
      }
      this.logger.log(`Resolving ${item.item.url}`);
      resolves.push(this.resolveItem(item, plugin));
    }
    return resolves;
  }

  private tickDownloads(): void {
    if (this.shuttingDown || this.restoring) {
      return;
    }
    for (let move = nextMove(this.items, this.maxConcurrent); move; move = nextMove(this.items, this.maxConcurrent)) {
      if (move.preempt) {
        this.logger.log(`${move.start.infos.fileName} takes the slot of ${move.preempt.infos.fileName}`);
        this.releaseSlot(move.preempt);
      }
      this.logger.log(`Starting download for ${move.start.infos.fileName}`);
      this.startTransfer(move.start);
    }
  }

  private snapshot(): LiveItem[] {
    return this.items.map((a) => ({
      item: a.item,
      infos: a.infos,
      filePath: a.filePath,
      restartAttempts: a.restartAttempts,
    }));
  }

  private extractionDir(fileName: string): string {
    return path.join(this.downloadsPath, fileName.replace(/\.[^.]+$/, ''));
  }

  private async cleanupExtraction(fileName: string): Promise<void> {
    if (fileName) {
      await fsp.rm(this.extractionDir(fileName), { recursive: true, force: true }).catch(() => {});
    }
  }

  private async cleanupArtifacts(filePath: string, fileName: string): Promise<void> {
    if (filePath) {
      discardPartial(filePath);
    }
    await this.cleanupExtraction(fileName);
  }
}
