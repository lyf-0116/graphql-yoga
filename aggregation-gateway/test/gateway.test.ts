import assert from 'node:assert/strict';
import { test } from 'node:test';

import { AggregationExecutor } from '../src/executor.ts';
import { parseOperation } from '../src/parser.ts';
import type { JSONObject } from '../src/types.ts';
import {
  buildSchema,
  EventSource,
  MemoryConnection,
  userLoader,
  widgetLoader,
} from './fixtures.ts';

function setup() {
  const users = userLoader();
  const widgets = widgetLoader();
  const executor = new AggregationExecutor(buildSchema(users, widgets));
  return { users, widgets, executor };
}

test('同一条查询里两个字段取同一关联对象，下游只请求一次', async () => {
  const { users, executor } = setup();
  const result = await executor.execute(`
    query {
      viewer { id name }
      me { id name }
    }
  `);

  assert.deepEqual(result.errors, []);
  assert.deepEqual(result.data.viewer, { id: 'u1', name: 'Ada' });
  assert.deepEqual(result.data.me, { id: 'u1', name: 'Ada' });
  assert.equal(users.stats.calls, 1, 'u1 只应触发一趟下游调用');
  assert.deepEqual(users.stats.batches, [['u1']]);
});

test('三层嵌套 + 列表中重复的关联对象按 key 去重，总量与不同 key 数成比例', async () => {
  const { users, widgets, executor } = setup();
  const result = await executor.execute(`
    query {
      viewer {
        id
        manager {
          id
          friends {
            id
            widgets { id label }
          }
        }
        friends {
          id
          widgets { id label }
        }
      }
    }
  `);

  assert.deepEqual(result.errors, []);
  const viewer = result.data.viewer as Record<string, unknown>;
  const manager = viewer.manager as Record<string, unknown>;
  assert.equal(manager.id, 'u2');
  const managerFriends = manager.friends as Array<Record<string, unknown>>;
  assert.deepEqual(
    managerFriends.map((friend) => friend.id),
    ['u1'],
  );
  const viewerFriends = viewer.friends as Array<Record<string, unknown>>;
  assert.deepEqual(
    viewerFriends.map((friend) => friend.id),
    ['u2', 'u3'],
  );

  // 真正访问到的用户只有 u1/u2/u3，每个只加载一次，与字段出现次数无关。
  const requestedUserKeys = users.stats.batches.flat().sort();
  assert.deepEqual(requestedUserKeys, ['u1', 'u2', 'u3']);
  for (const batch of users.stats.batches) {
    assert.equal(
      new Set(batch).size,
      batch.length,
      '同一趟批处理里不应出现重复 key',
    );
  }
  const requestedWidgetKeys = widgets.stats.batches.flat().sort();
  assert.deepEqual(requestedWidgetKeys, [1, 2, 3]);
  for (const batch of widgets.stats.batches) {
    assert.equal(new Set(batch).size, batch.length);
  }
});

test('同一 tick 内多个不同 key 合并为一趟批量调用，重复 key 不进批次', async () => {
  const { users, executor } = setup();
  await executor.execute(`
    query {
      viewer {
        friends { id name }
      }
    }
  `);
  // u1（viewer）先单独发起；friends 的 u2/u3 在同一 tick 合并成一趟。
  const flatKeys = users.stats.batches.flat();
  assert.deepEqual(flatKeys.sort(), ['u1', 'u2', 'u3']);
  assert.ok(
    users.stats.batches.some(
      (batch) => batch.length === 2 && batch.includes('u2') && batch.includes('u3'),
    ),
    'u2/u3 应当合并在同一趟批量调用里',
  );
  for (const batch of users.stats.batches) {
    assert.equal(new Set(batch).size, batch.length);
  }
});

test('单趟开销恒定：同 tick 内无论多少个字段引用同一 key，下游都只收一个 key', async () => {
  const { users, executor } = setup();
  await executor.execute(`
    query {
      viewer { id }
      me { id }
    }
  `);
  assert.equal(users.stats.calls, 1);
  assert.deepEqual(users.stats.batches, [['u1']]);
});

test('单字段解析抛错只让该字段为 null，兄弟字段与嵌套字段照常返回', async () => {
  const { executor } = setup();
  const result = await executor.execute(`
    query {
      alwaysOne
      flaky
      viewer { id name broken }
    }
  `);

  assert.equal(result.data.alwaysOne, 1);
  assert.equal(result.data.flaky, null);
  const viewer = result.data.viewer as Record<string, unknown>;
  assert.equal(viewer.id, 'u1');
  assert.equal(viewer.name, 'Ada');
  assert.equal(viewer.broken, null);
  assert.equal(result.errors.length, 2);
  assert.deepEqual(result.errors[0]!.path, ['flaky']);
  assert.equal(result.errors[0]!.message, 'boom');
  assert.deepEqual(result.errors[1]!.path, ['viewer', 'broken']);
});

test('下游对某个 key 返回 Error 时只影响引用它的字段，不波及同批其它 key', async () => {
  const { users, executor } = setup();
  const result = await executor.execute(`
    query {
      viewer { id }
      missingUser { id }
    }
  `);
  assert.equal(
    (result.data.viewer as JSONObject).id,
    'u1',
  );
  assert.equal(result.data.missingUser, null);
  assert.equal(result.errors.length, 1);
  assert.deepEqual(result.errors[0]!.path, ['missingUser']);
});

test('别名与字段严格一一对应，换别名不串值', async () => {
  const { executor } = setup();
  const result = await executor.execute(`
    query {
      currentUser: viewer {
         userId: id
         displayName: name
      }
      otherUser: me {
        userId: id
        displayName: name
      }
      value: alwaysOne
    }
  `);

  assert.deepEqual(result.errors, []);
  assert.deepEqual(Object.keys(result.data).sort(), [
    'currentUser',
    'otherUser',
    'value',
  ]);
  assert.deepEqual(result.data.currentUser, {
    userId: 'u1',
    displayName: 'Ada',
  });
  assert.deepEqual(result.data.otherUser, {
    userId: 'u1',
    displayName: 'Ada',
  });
  assert.equal(result.data.value, 1);
  assert.equal(
    (result.data.currentUser as Record<string, unknown>).name,
    undefined,
    '真实字段名不能泄漏到别名键上',
  );
});

test('同一字段在不同位置使用不同别名时各自独立映射', async () => {
  const { executor } = setup();
  const result = await executor.execute(`
    query {
      viewer {
        a: name
        b: id
        c: name
      }
    }
  `);
  assert.deepEqual(result.data.viewer, { a: 'Ada', b: 'u1', c: 'Ada' });
});

test('解析器层面别名就是响应键、字段名保持真实名称', () => {
  const operation = parseOperation(`
    subscription onUser { userAdded: viewer { id: id name: name } }
  `);
  assert.equal(operation.kind, 'subscription');
  const root = operation.selections[0]!;
  assert.equal(root.fieldName, 'viewer');
  assert.equal(root.responseKey, 'userAdded');
  assert.deepEqual(
    root.selections.map((selection) => [
      selection.responseKey,
      selection.fieldName,
    ]),
    [
      ['id', 'id'],
      ['name', 'name'],
    ],
  );
});

test('请求结束后去重缓存不跨请求残留，两条请求各自独立计数', async () => {
  const { users, executor } = setup();
  const query = `query { viewer { id } me { id } }`;
  const first = await executor.execute(query);
  const second = await executor.execute(query);
  assert.deepEqual(first.errors, []);
  assert.deepEqual(second.data, first.data);
  assert.equal(users.stats.calls, 2, '每条请求各打一趟，缓存不跨请求');
  assert.deepEqual(users.stats.batches, [['u1'], ['u1']]);
});

test('请求被 abort 时在途加载被拒绝且字段记为错误，作用域随即释放', async () => {
  const users = userLoader();
  const widgets = widgetLoader();
  const executor = new AggregationExecutor(buildSchema(users, widgets));
  const controller = new AbortController();
  const pending = executor.execute(
    `query { viewer { id friends { id } } }`,
    { signal: controller.signal },
  );
  controller.abort();
  const result = await pending;
  assert.ok(result.errors.length > 0);
  assert.match(result.errors[0]!.message, /aborted/);
});

test('客户端断开后不再推送、不再写连接，订阅资源完整清理', async () => {
  const users = userLoader();
  const widgets = widgetLoader();
  const source = new EventSource();
  const executor = new AggregationExecutor(
    buildSchema(users, widgets, 'boom', source),
  );
  const connection = new MemoryConnection();
  const handle = await executor.subscribe(
    `
      subscription {
        events { id name }
      }
    `,
    connection,
  );

  connection.close();
  source.push({ id: 'u1', name: 'Ada', __type__: 'User' });
  source.done();
  // 等待 pump 观察到断开并完成清理。
  await handle.done;
  assert.deepEqual(connection.sent, []);
  assert.doesNotThrow(() => {
    // 已清理后重复 unsubscribe 必须幂等、无尾巴。
    handle.unsubscribe();
    handle.unsubscribe();
  });
});

test('订阅在连接存活期间逐事件推送，断开后后续事件全部丢弃', async () => {
  const users = userLoader();
  const widgets = widgetLoader();
  const source = new EventSource();
  const executor = new AggregationExecutor(
    buildSchema(users, widgets, 'boom', source),
  );
  const connection = new MemoryConnection();
  const handle = await executor.subscribe(
    `subscription { events { id name } }`,
    connection,
  );

  source.push({ id: 'u1', name: 'Ada', __type__: 'User' });
  source.push({ id: 'u2', name: 'Lin', __type__: 'User' });
  await waitUntil(() => connection.sent.length === 2);
  assert.equal(connection.sent.length, 2);
  assert.deepEqual(connection.sent[0], {
    data: { id: 'u1', name: 'Ada' },
  });

  connection.close();
  source.push({ id: 'u3', name: 'Moe', __type__: 'User' });
  source.done();
  await handle.done;
  assert.equal(connection.sent.length, 2, '断开后的事件不能再写入连接');
  assert.equal(users.stats.batches.flat().filter((key) => key === 'u3').length, 0);
});

async function waitUntil(
  predicate: () => boolean,
  timeoutMs = 1000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) {
      throw new Error('waitUntil timed out');
    }
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
}
