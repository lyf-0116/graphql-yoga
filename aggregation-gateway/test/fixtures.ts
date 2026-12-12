import { typedObject } from '../src/executor.ts';
import type {
  BatchLoader,
  ClientConnection,
  JSONObject,
  SchemaConfig,
} from '../src/types.ts';

export interface DownstreamStats {
  /** 下游真正被调用的趟数（每次批量调用算一趟）。 */
  calls: number;
  /** 每一趟实际请求的 key 列表。 */
  batches: Array<ReadonlyArray<string | number>>;
}

export interface InstrumentedLoader<K extends string | number, V> {
  loader: BatchLoader<K, V>;
  stats: DownstreamStats;
}

/** 带计数的下游加载器：同一批 key 按序返回值，缺失的 key 返回 Error。 */
export function instrumentedLoader<K extends string | number, V>(
  store: Readonly<Record<string, V>>,
  missingMessage = 'not found',
): InstrumentedLoader<K, V> {
  const stats: DownstreamStats = { calls: 0, batches: [] };
  const loader: BatchLoader<K, V> = (keys) => {
    stats.calls += 1;
    stats.batches.push([...keys]);
    return keys.map((key) => {
      const value = store[String(key)];
      return value === undefined
        ? (new Error(`${missingMessage}: ${String(key)}`) as Error)
        : value;
    });
  };
  return { loader, stats };
}

export interface UserRecord extends JSONObject {
  id: string;
  name: string;
  managerId: string | null;
  friendIds: string[];
  widgetIds: number[];
}

export interface WidgetRecord extends JSONObject {
  id: number;
  label: string;
  ownerId: string;
}

export const USERS: Record<string, UserRecord> = {
  u1: {
    id: 'u1',
    name: 'Ada',
    managerId: 'u2',
    friendIds: ['u2', 'u3'],
    widgetIds: [1, 2],
  },
  u2: {
    id: 'u2',
    name: 'Lin',
    managerId: 'u3',
    friendIds: ['u1'],
    widgetIds: [2, 3],
  },
  u3: {
    id: 'u3',
    name: 'Moe',
    managerId: null,
    friendIds: ['u1', 'u2'],
    widgetIds: [3],
  },
};

export const WIDGETS: Record<string, WidgetRecord> = {
  '1': { id: 1, label: 'widget-1', ownerId: 'u1' },
  '2': { id: 2, label: 'widget-2', ownerId: 'u1' },
  '3': { id: 3, label: 'widget-3', ownerId: 'u2' },
};

export function userLoader(): InstrumentedLoader<string, JSONObject> {
  return instrumentedLoader<string, JSONObject>(
    Object.fromEntries(
      Object.entries(USERS).map(([id, record]) => [
        id,
        typedObject('User', { ...record }),
      ]),
    ),
    'user not found',
  );
}

export function widgetLoader(): InstrumentedLoader<number, JSONObject> {
  return instrumentedLoader<number, JSONObject>(
    Object.fromEntries(
      Object.entries(WIDGETS).map(([id, record]) => [
        id,
        typedObject('Widget', { ...record }),
      ]),
    ),
    'widget not found',
  );
}

export function buildSchema(
  users: InstrumentedLoader<string, JSONObject>,
  widgets: InstrumentedLoader<number, JSONObject>,
  flakyMessage = 'boom',
  eventSource?: AsyncIterable<JSONObject>,
): SchemaConfig {
  return {
    query: {
      viewer: ({ request }) => request.load(users.loader, 'u1'),
      me: ({ request }) => request.load(users.loader, 'u1'),
      user: ({ request, source }) => {
        const id = (source as JSONObject | null)?.id ?? 'u1';
        return request.load(users.loader, String(id));
      },
      missingUser: ({ request }) => request.load(users.loader, 'uX'),
      flaky: () => Promise.reject(new Error(flakyMessage)),
      alwaysOne: () => 1,
      events: () => eventSource as unknown as JSONObject,
    },
    types: {
      User: {
        name: 'User',
        fields: {
          id: ({ source }) => (source as UserRecord).id,
          name: ({ source }) => (source as UserRecord).name,
          manager: ({ source, request }) => {
            const managerId = (source as UserRecord).managerId;
            return managerId
              ? request.load(users.loader, managerId)
              : null;
          },
          friends: ({ source, request }) =>
            Promise.all(
              (source as UserRecord).friendIds.map((id) =>
                request.load(users.loader, id),
              ),
            ) as Promise<JSONObject[]>,
          widgets: ({ source, request }) =>
            Promise.all(
              (source as UserRecord).widgetIds.map((id) =>
                request.load(widgets.loader, id),
              ),
            ) as Promise<JSONObject[]>,
          broken: () => {
            throw new Error('nested boom');
          },
        },
      },
      Widget: {
        name: 'Widget',
        fields: {
          id: ({ source }) => (source as WidgetRecord).id,
          label: ({ source }) => (source as WidgetRecord).label,
          owner: ({ source, request }) =>
            request.load(
              users.loader,
              (source as WidgetRecord).ownerId,
            ),
        },
      },
    },
  };
}

/** 可控的内存连接：可手动关闭，记录所有推送。 */
export class MemoryConnection implements ClientConnection {
  open = true;
  readonly sent: JSONObject[] = [];

  send(event: JSONObject): void {
    if (!this.open) {
      throw new Error('cannot write to a closed connection');
    }
    this.sent.push(event);
  }

  close(): void {
    this.open = false;
  }
}

/** 可控的异步事件源，支持外部 push 与 done 结束。 */
export class EventSource implements AsyncIterable<JSONObject> {
  private readonly queue: JSONObject[] = [];
  private waiting:
    | ((result: IteratorResult<JSONObject>) => void)
    | null = null;
  private finished = false;
  pulls = 0;

  push(event: JSONObject): void {
    if (this.finished) {
      return;
    }
    if (this.waiting) {
      const waiter = this.waiting;
      this.waiting = null;
      waiter({ value: event, done: false });
    } else {
      this.queue.push(event);
    }
  }

  done(): void {
    this.finished = true;
    this.waiting?.({ value: undefined, done: true });
    this.waiting = null;
  }

  [Symbol.asyncIterator](): AsyncIterator<JSONObject> {
    return {
      next: () => {
        this.pulls += 1;
        const queued = this.queue.shift();
        if (queued) {
          return Promise.resolve({ value: queued, done: false });
        }
        if (this.finished) {
          return Promise.resolve({
            value: undefined,
            done: true,
          } as IteratorResult<JSONObject>);
        }
        return new Promise((resolve) => {
          this.waiting = resolve;
        });
      },
      return: () => {
        this.finished = true;
        this.waiting = null;
        return Promise.resolve({
          value: undefined,
          done: true,
        } as IteratorResult<JSONObject>);
      },
    };
  }
}
