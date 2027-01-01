import { DownloadingInfos, DownloadStatus } from '@/schemas/DownloadItem';

const RUNNING_STATUSES = [DownloadStatus.Downloading, DownloadStatus.Extracting];

export type Schedulable = {
  infos: Pick<DownloadingInfos, 'status' | 'size' | 'downloaded' | 'paused' | 'priority' | 'retryAt'>;
  resolved?: { resumable?: boolean };
};

/** An unknown size goes last: nothing says it is small. */
function remainingBytes({ infos }: Schedulable): number {
  return infos.size === null ? Number.MAX_SAFE_INTEGER : Math.max(infos.size - infos.downloaded, 0);
}

/** Priority first, then the least left to download; ties keep the registration order. */
function byUrgency(a: Schedulable, b: Schedulable): number {
  return Number(b.infos.priority ?? false) - Number(a.infos.priority ?? false) || remainingBytes(a) - remainingBytes(b);
}

export type NextMove<T> = { start: T; preempt?: T };

/**
 * Decides which waiting download starts now. Running downloads are left alone, except
 * that a priority one takes the slot of the non-priority one with the most left.
 */
export function nextMove<T extends Schedulable>(items: T[], maxConcurrent: number): NextMove<T> | undefined {
  const [start] = items
    .filter((i) => i.infos.status === DownloadStatus.Suspended && !i.infos.paused && !i.infos.retryAt)
    .sort(byUrgency);
  if (!start) {
    return undefined;
  }
  if (items.filter((i) => RUNNING_STATUSES.includes(i.infos.status)).length < maxConcurrent) {
    return { start };
  }
  const preempt = start.infos.priority
    ? items
        .filter(
          (i) => i.infos.status === DownloadStatus.Downloading && !i.infos.priority && i.resolved?.resumable !== false,
        )
        .sort(byUrgency)
        .at(-1)
    : undefined;
  return preempt && { start, preempt };
}
