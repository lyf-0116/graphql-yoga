import type { BatchLoader, RequestScope } from './types.ts';

type Key = string | number;

interface Waiter<V> {
  resolve: (value: V) => void;
  reject: (error: Error) => void;
}

interface CacheEntry<V> {
  /** 已落定的值（成功结果或失败错误），命中后直接复用。 */
  settled?:
    | { ok: true; value: V }
    | { ok: false; error: Error }
    | undefined;
  /** 尚未 flush 的在途批次信息与所有等待者。 */
  pending?: {
    batch: PendingBatch;
    index: number;
    waiters: Array<Waiter<V>>;
  } | undefined;
}

interface PendingBatch {
  loader: BatchLoader<Key, unknown>;
  keys: Key[];
  /** key 在本批次中的下标 -> 缓存条目。 */
  entries: Array<CacheEntry<unknown>>;
  flushed: boolean;
}

/**
 * 每条请求一个实例。
 *
 * 去重：以 (loader, key) 为缓存键，同一条请求内第二次 load 直接复用第一次
 * 的结果，下游不会被打第二遍；多个字段同时等待同一 key 时共享同一个在途请求。
 * 批处理：同步执行阶段收集到的多个 key 在 microtask 里合并成一次 loader 调用，
 * 单趟下游开销与字段数量无关，只取决于真正发起了几批。
 */
export class ScopedRequest implements RequestScope {
  readonly signal: AbortSignal;
  ended = false;

  private readonly controller = new AbortController();
  /** loader -> (key -> 缓存条目)。请求结束时整体清空，不跨请求残留。 */
  private readonly caches = new Map<
    BatchLoader<Key, unknown>,
    Map<Key, CacheEntry<unknown>>
  >();
  /** 所有尚未 flush 的批次，便于 abort/end 时统一拒绝、保证不留尾巴。 */
  private readonly activeBatches = new Set<PendingBatch>();
  /** 每个 loader 当前正在收集、尚未 flush 的批次；flush 后立即清空。 */
  private readonly openBatch = new Map<
    BatchLoader<Key, unknown>,
    PendingBatch
  >();
  /** 每个 loader 已排定的 flush 微任务，保证同步阶段只排一次。 */
  private readonly flushScheduled = new Set<BatchLoader<Key, unknown>>();
  private readonly abortListener = () => this.rejectAll(new AbortError());

  constructor(externalSignal?: AbortSignal) {
    this.signal = this.controller.signal;
    if (externalSignal) {
      if (externalSignal.aborted) {
        this.controller.abort(externalSignal.reason);
      } else {
        externalSignal.addEventListener(
          'abort',
          () => this.controller.abort(externalSignal.reason),
          { once: true },
        );
      }
    }
    this.signal.addEventListener('abort', this.abortListener);
  }

  load<K extends Key, V>(loader: BatchLoader<K, V>, key: K): Promise<V> {
    if (this.ended) {
      return Promise.reject(new RequestEndedError());
    }
    if (this.signal.aborted) {
      return Promise.reject(new AbortError());
    }

    const cache = this.loaderCache(
      loader as BatchLoader<Key, unknown>,
    ) as Map<K, CacheEntry<V>>;
    const existing = cache.get(key);
    if (existing?.settled) {
      return existing.settled.ok
        ? Promise.resolve(existing.settled.value)
        : Promise.reject(existing.settled.error);
    }
    if (existing?.pending) {
      return new Promise<V>((resolve, reject) => {
        existing.pending!.waiters.push({ resolve, reject });
      });
    }

    const entry: CacheEntry<V> = {};
    cache.set(key, entry);
    // 入桶必须同步完成：new Promise 的执行器在有人消费（.then）之前不会运行，
    // 若延迟到那时才入桶，同 tick 的兄弟 key 早已各自 flush，无法合批。
    const batch = this.currentBatch(
      loader as BatchLoader<Key, unknown>,
    ) as PendingBatch;
    const index = batch.keys.length;
    batch.keys.push(key);
    batch.entries.push(entry as CacheEntry<unknown>);
    entry.pending = {
      batch,
      index,
      waiters: [],
    };
    const deferred = new Promise<V>((resolve, reject) => {
      entry.pending!.waiters.push({ resolve, reject });
    });
    this.scheduleFlush(batch);
    return deferred;
  }

  end(): void {
    if (this.ended) {
      return;
    }
    this.ended = true;
    if (!this.signal.aborted) {
      this.controller.abort(new RequestEndedError());
    }
    this.rejectAll(new RequestEndedError());
    this.caches.clear();
    this.activeBatches.clear();
    this.openBatch.clear();
    this.signal.removeEventListener('abort', this.abortListener);
  }

  private loaderCache(
    loader: BatchLoader<Key, unknown>,
  ): Map<Key, CacheEntry<unknown>> {
    let map = this.caches.get(loader);
    if (!map) {
      map = new Map();
      this.caches.set(loader, map);
    }
    return map;
  }

  private currentBatch(loader: BatchLoader<Key, unknown>): PendingBatch {
    let batch = this.openBatch.get(loader);
    if (!batch) {
      batch = {
        loader,
        keys: [],
        entries: [],
        flushed: false,
      };
      this.activeBatches.add(batch);
      this.openBatch.set(loader, batch);
    }
    return batch;
  }

  private scheduleFlush(batch: PendingBatch): void {
    if (this.flushScheduled.has(batch.loader)) {
      return;
    }
    this.flushScheduled.add(batch.loader);
    // 用 Promise 链而非 queueMicrotask：同步执行阶段后续的 load 仍会进入
    // 同一个 openBatch，直到微任务真正运行时才封口 flush。
    Promise.resolve().then(() => {
      this.flushScheduled.delete(batch.loader);
      const pending = this.openBatch.get(batch.loader);
      if (!pending || pending !== batch) {
        return;
      }
      pending.flushed = true;
      this.openBatch.delete(batch.loader);
      void this.flush(pending);
    });
  }

  private async flush(batch: PendingBatch): Promise<void> {
    if (this.ended || this.signal.aborted) {
      return;
    }
    const keys = [...batch.keys];
    let values: ReadonlyArray<unknown>;
    try {
      values = await batch.loader(keys);
    } catch (error) {
      this.failBatch(batch, toError(error));
      return;
    }
    if (this.ended) {
      return;
    }
    if (values.length !== keys.length) {
      this.failBatch(
        batch,
        new Error(
          `loader returned ${values.length} values for ${keys.length} keys`,
        ),
      );
      return;
    }
    for (let index = 0; index < keys.length; index += 1) {
      const entry = batch.entries[index] as CacheEntry<unknown>;
      const value = values[index];
      const waiters = entry.pending?.waiters ?? [];
      entry.pending = undefined;
      if (value instanceof Error) {
        entry.settled = { ok: false, error: value };
        for (const waiter of waiters) {
          waiter.reject(value);
        }
      } else {
        entry.settled = { ok: true, value };
        for (const waiter of waiters) {
          waiter.resolve(value);
        }
      }
    }
    this.activeBatches.delete(batch);
  }

  private failBatch(batch: PendingBatch, error: Error): void {
    for (const entry of batch.entries) {
      const waiters = entry.pending?.waiters ?? [];
      entry.pending = undefined;
      entry.settled = { ok: false, error };
      for (const waiter of waiters) {
        waiter.reject(error);
      }
    }
    this.activeBatches.delete(batch);
  }

  private rejectAll(error: Error): void {
    for (const batch of this.activeBatches) {
      for (const entry of batch.entries) {
        const waiters = entry.pending?.waiters ?? [];
        entry.pending = undefined;
        entry.settled = { ok: false, error };
        for (const waiter of waiters) {
          waiter.reject(error);
        }
      }
    }
    this.activeBatches.clear();
  }
}

export class AbortError extends Error {
  constructor() {
    super('request aborted');
    this.name = 'AbortError';
  }
}

export class RequestEndedError extends Error {
  constructor() {
    super('request scope has ended');
    this.name = 'RequestEndedError';
  }
}

function toError(value: unknown): Error {
  return value instanceof Error ? value : new Error(String(value));
}
