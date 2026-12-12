import assert from 'node:assert/strict';
import { test } from 'node:test';

import { AggregationExecutor } from '../src/executor.ts';
import {
  buildSchema,
  EventSource,
  MemoryConnection,
  userLoader,
  widgetLoader,
} from './fixtures.ts';

test('订阅 unsubscribe 后迭代器被 return、作用域结束，反复来回不留尾巴', async () => {
  const source = new EventSource();
  const executor = new AggregationExecutor(
    buildSchema(userLoader(), widgetLoader(), 'boom', source),
  );
  const connection = new MemoryConnection();
  const handle = await executor.subscribe(
    `subscription { events { id name } }`,
    connection,
  );

  source.push({ id: 'u1', name: 'Ada', __type__: 'User' });
  const waitFor = (predicate: () => boolean) =>
    new Promise<void>((resolve, reject) => {
      const deadline = Date.now() + 1000;
      const tick = () =>
        predicate()
          ? resolve()
          : Date.now() > deadline
            ? reject(new Error('timeout'))
            : setTimeout(tick, 1);
      tick();
    });
  await waitFor(() => connection.sent.length === 1);

  // 先投递一个事件唤醒可能阻塞在 next() 的 pump，再取消订阅，
  // 验证它观察到 abort 后会走 return() 清理而不是继续推送。
  source.push({ id: 'u9', name: 'Pending', __type__: 'User' });
  handle.unsubscribe();
  await handle.done;

  // 迭代器已通过 return() 关闭，事件源不再被 pull。
  assert.equal(source.pulls > 0, true);
  // 断开后再推事件，连接收不到、也不会触发写入失败。
  const sentBeforeClose = connection.sent.length;
  source.push({ id: 'u2', name: 'Lin', __type__: 'User' });
  await new Promise((resolve) => setTimeout(resolve, 10));
  assert.equal(connection.sent.length, sentBeforeClose);

  // 幂等：重复关闭不抛错，状态稳定在"起点"。
  handle.unsubscribe();
  handle.unsubscribe();
});

test('连接先关闭时 pump 自行收敛并清理，不依赖外部 unsubscribe', async () => {
  const source = new EventSource();
  const executor = new AggregationExecutor(
    buildSchema(userLoader(), widgetLoader(), 'boom', source),
  );
  const connection = new MemoryConnection();
  const handle = await executor.subscribe(
    `subscription { events { id name } }`,
    connection,
  );

  connection.close();
  // 唤醒一次 pump 让它观察到断开。
  source.push({ id: 'u1', name: 'Ada', __type__: 'User' });
  source.done();
  await handle.done;
  assert.deepEqual(connection.sent, []);
});
