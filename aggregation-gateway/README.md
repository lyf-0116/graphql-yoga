# aggregation-gateway

零外部运行时依赖的接口聚合网关（TypeScript，原生 ESM）。针对一条请求携带十几个
字段、三层嵌套的聚合场景，解决四类故障并满足固定的开销约束。

## 解决的问题

### 1. 同一关联对象被重复取数，下游被打多倍流量

每条请求创建独立的 `ScopedRequest`（`src/request-scope.ts`），以
`(loader, key)` 为缓存键：

- 同一请求内第二次 `load(loader, key)` 直接复用第一次的在途/落定结果，
  下游只收到一次请求。
- 同一微任务批次内的多个不同 key 自动合并成一次批量 loader 调用（DataLoader
  模式），单趟下游开销与字段数量无关。
- 缓存与批次挂在请求作用域上，请求结束整体丢弃，**绝不跨请求复用**。

### 2. 客户端断开后服务端仍往连接推数据、持续报写入失败

`SubscriptionHandle`（`src/executor.ts`）在每次推送前检查 `connection.open`
与中止信号：

- 连接关闭或 `unsubscribe()` 后立即停止读取事件源、调用迭代器
  `return()` 释放资源、结束请求作用域。
- 断开后到达的事件既不会投影也不会写入连接，从根上消除写入失败日志。
- 清理逻辑幂等，反复调用 `unsubscribe()` 不抛错、不留定时器或监听器尾巴。

### 3. 单字段解析抛错导致整条响应失败

执行器对每个字段独立容错（`startField` 的 `.catch`）：

- 出错字段写 `null` 并在 `errors` 中记录精确 `path`，兄弟字段与嵌套字段照常返回。
- 下游批量返回中某个 key 是 `Error` 时，只影响引用该 key 的字段，同批其它 key
  不受牵连。

### 4. 别名一换结果串到别的字段

解析阶段（`src/parser.ts`）就把 `responseKey`（别名或字段名）与 `fieldName`
（真实字段名）拆成两个独立属性：

- 解析器只用 `fieldName` 查找，响应对象只按 `responseKey` 写入。
- 别名怎么换都不会污染字段解析，同名字段在不同位置用不同别名也各自独立。

## 开销约束

- **总量与不同 key 数成比例**：无论一个关联被多少字段、多少嵌套层级引用，
  整条请求里每个 key 只加载一次（见 `test/scale-and-cleanup.test.ts`）。
- **单趟开销恒定**：同一微任务内收集的 key 合并为一批，一趟 loader 调用
  处理整批，不随引用字段数线性增长。
- **请求结束回到起点**：`end()` 清空缓存、批次与等待者，拒绝所有在途加载，
  不残留任何跨请求状态。

## 目录结构

- `src/types.ts` — 核心类型
- `src/parser.ts` — GraphQL 子集查询解析（字段/别名/嵌套/订阅）
- `src/request-scope.ts` — 请求级去重缓存 + 同 tick 批处理
- `src/executor.ts` — 两阶段执行、字段级容错、订阅生命周期
- `test/` — 18 个测试，覆盖四类故障、规模约束与资源清理

## 运行

```bash
bun test test/       # 运行全部测试
bun run typecheck    # 严格 TypeScript 类型检查
```
