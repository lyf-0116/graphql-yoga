import assert from 'node:assert/strict';
import { test } from 'node:test';

import { AggregationExecutor } from '../src/executor.ts';
import { ScopedRequest } from '../src/request-scope.ts';
import type {
  BatchLoader,
  JSONObject,
  RequestScope,
} from '../src/types.ts';

/**
 * 构造一条"宽"查询：根级 N 个字段都引用同一批 K 个关联对象，
 * 且每个对象再嵌套一层。字段总数 = N * K（还不含嵌套层），
 * 但下游请求量必须只与不同 key 数 K 成比例，与 N 无关。
 */
test('十几字段三层嵌套：下游总量与不同 key 数成比例，与字段出现次数无关', async () => {
  const keys = ['k1', 'k2', 'k3', 'k4'];
  const downstreamCalls: Array<ReadonlyArray<string>> = [];
  const loader: BatchLoader<string, JSONObject> = (batch) => {
    downstreamCalls.push([...batch]);
    return batch.map((key) => ({
      __type__: 'Item',
      id: key,
      label: `label-${key}`,
    }));
  };

  const rootFields: Record<string, (ctx: { request: RequestScope }) => Promise<JSONObject>> = {};
  for (let i = 0; i < 12; i += 1) {
    rootFields[`field${i}`] = ({ request }) =>
      Promise.all(keys.map((key) => request.load(loader, key))).then(
        (items) => ({ __type__: 'Collection', items }),
      );
  }

  const executor = new AggregationExecutor({
    query: rootFields,
    types: {
      Collection: {
        name: 'Collection',
        fields: {
          items: ({ source }) =>
            (source as { items: JSONObject[] }).items,
        },
      },
      Item: {
        name: 'Item',
        fields: {
          id: ({ source }) => (source as { id: string }).id,
          label: ({ source }) => (source as { label: string }).label,
        },
      },
    },
  });

  const rootSelection = Object.keys(rootFields)
    .map(
      (name) =>
        `${name} { items { id label } }`,
    )
    .join('\n');
  const result = await executor.execute(`query { ${rootSelection} }`);

  assert.deepEqual(result.errors, []);
  const requestedKeys = downstreamCalls.flat();
  // 无论 12 个字段重复引用多少次，每个 key 在整条请求里只出现一次。
  assert.deepEqual([...new Set(requestedKeys)].sort(), [...keys].sort());
  assert.equal(requestedKeys.length, keys.length);

  // 同 tick 的 key 合并为单趟：第一层加载应当只有一批（单趟开销恒定）。
  assert.equal(downstreamCalls.length, 1);
  assert.deepEqual([...downstreamCalls[0]!].sort(), [...keys].sort());

  // 每个根字段都拿到完整且互不串值的结果。
  for (const name of Object.keys(rootFields)) {
    const collection = result.data[name] as {
      items: Array<{ id: string; label: string }>;
    };
    assert.equal(collection.items.length, keys.length);
    assert.deepEqual(
      collection.items.map((item) => item.id),
      keys,
    );
  }
});

test('请求结束后 ScopedRequest 拒绝新的加载并清空缓存，无跨请求尾巴', async () => {
  const scope = new ScopedRequest();
  const loader: BatchLoader<string, string> = (batch) =>
    batch.map((key) => `v-${key}`);
  const first = await scope.load(loader, 'a');
  assert.equal(first, 'v-a');
  scope.end();
  await assert.rejects(() => scope.load(loader, 'b'), /ended/);
  assert.equal(scope.ended, true);
  // 重复 end 幂等。
  assert.doesNotThrow(() => scope.end());
});

test('外部 AbortSignal 中断时在途加载被拒绝，缓存随即失效', async () => {
  const controller = new AbortController();
  const scope = new ScopedRequest(controller.signal);
  const pending = scope.load(
    () => new Promise<ReadonlyArray<string>>(() => undefined),
    'slow',
  );
  controller.abort();
  await assert.rejects(pending, /aborted/);
  scope.end();
});
