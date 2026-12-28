import { DownloadStatus } from '@/schemas/DownloadItem';
import { nextMove, Schedulable } from '@/services/download-scheduler';

type Item = Schedulable & { name: string };

function item(name: string, status: DownloadStatus, left: number | null, extra: Partial<Item['infos']> = {}): Item {
  return { name, infos: { status, size: left === null ? null : left + 100, downloaded: 100, ...extra } };
}
const waiting = (name: string, left: number | null, extra = {}) => item(name, DownloadStatus.Suspended, left, extra);
const running = (name: string, left: number, extra = {}) => item(name, DownloadStatus.Downloading, left, extra);
const names = (items: Item[], max: number) => {
  const move = nextMove(items, max);
  return move && [move.start.name, move.preempt?.name];
};
const priority = true;

describe('nextMove', () => {
  it.each<[string, Item[], number, (string | undefined)[] | undefined]>([
    ['starts the least left to download', [waiting('big', 900), waiting('small', 10)], 1, ['small', undefined]],
    ['puts unknown sizes last', [waiting('unknown', null), waiting('big', 900)], 1, ['big', undefined]],
    ['keeps the registration order on a tie', [waiting('a', 5), waiting('b', 5)], 1, ['a', undefined]],
    ['skips paused items', [waiting('paused', 1, { paused: true }), waiting('b', 5)], 1, ['b', undefined]],
    ['puts priority before size', [waiting('small', 1), waiting('prio', 900, { priority })], 1, ['prio', undefined]],
    [
      'orders priority items by what is left',
      [waiting('p-big', 900, { priority }), waiting('p-small', 5, { priority })],
      1,
      ['p-small', undefined],
    ],
    ['never swaps a running download by size', [running('big', 900), waiting('small', 1)], 1, undefined],
    [
      'replaces the non-priority download with the most left',
      [running('a', 10), running('b', 500), running('p', 900, { priority }), waiting('prio', 50, { priority })],
      3,
      ['prio', 'b'],
    ],
    [
      'prefers a free slot to a replacement',
      [running('a', 10), waiting('prio', 50, { priority })],
      2,
      ['prio', undefined],
    ],
    [
      'waits when every slot holds a priority download',
      [running('p', 10, { priority }), waiting('prio', 1, { priority })],
      1,
      undefined,
    ],
    [
      'never replaces an extraction',
      [item('x', DownloadStatus.Extracting, 0), waiting('prio', 1, { priority })],
      1,
      undefined,
    ],
    [
      'never replaces a stream that cannot resume',
      [{ ...running('push', 10), resolved: { resumable: false } }, waiting('prio', 1, { priority })],
      1,
      undefined,
    ],
  ])('%s', (_label, items, max, expected) => {
    expect(names(items, max)).toEqual(expected);
  });
});
