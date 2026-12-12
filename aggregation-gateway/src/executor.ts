import { parseOperation } from './parser.ts';
import { ScopedRequest } from './request-scope.ts';
import type {
  ClientConnection,
  ExecutionResult,
  FieldContext,
  FieldError,
  FieldResolver,
  JSONObject,
  JSONValue,
  ObjectTypeConfig,
  OperationNode,
  RequestScope,
  SchemaConfig,
  SelectionNode,
} from './types.ts';

const OBJECT_TYPE_TAG = '__type__';

/** 解析器返回对象时用 __type__ 标注其 schema 类型，便于下钻选择集。 */
export function typedObject(typeName: string, value: JSONObject): JSONObject {
  return { ...value, [OBJECT_TYPE_TAG]: typeName };
}

export interface ExecuteOptions {
  signal?: AbortSignal;
}

/**
 * 聚合执行器。
 *
 * 错误隔离：每个字段独立 try/catch，抛错只在该字段位置写 null 并记录 path，
 * 兄弟字段与嵌套字段不受影响。
 * 别名正确性：响应对象只按 selection.responseKey 写入，fieldName 仅用于找解析器，
 * 二者在 AST 阶段就已分开，别名怎么换都不会串值。
 */
export class AggregationExecutor {
  constructor(private readonly schema: SchemaConfig) {}

  async execute(
    query: string | OperationNode,
    options: ExecuteOptions = {},
  ): Promise<ExecutionResult> {
    const operation =
      typeof query === 'string' ? parseOperation(query) : query;
    if (operation.kind !== 'query') {
      throw new Error(
        `use subscribe() for "${operation.kind}" operations, not execute()`,
      );
    }
    const request = new ScopedRequest(options.signal);
    const errors: FieldError[] = [];
    try {
      const data = await this.runSelectionSet(
        operation.selections,
        null,
        this.schema.query,
        [],
        request,
        errors,
      );
      return { data: stripInternalTag(data) as JSONObject, errors };
    } finally {
      // 请求结束即释放去重缓存与在途批次，回到起点、不留尾巴。
      request.end();
    }
  }

  async subscribe(
    query: string | OperationNode,
    connection: ClientConnection,
    options: ExecuteOptions = {},
  ): Promise<SubscriptionHandle> {
    const operation =
      typeof query === 'string' ? parseOperation(query) : query;
    if (operation.kind !== 'subscription') {
      throw new Error('subscribe() requires a subscription operation');
    }
    const rootField = operation.selections[0];
    if (!rootField || operation.selections.length !== 1) {
      throw new Error('a subscription must select exactly one root field');
    }
    const resolver = this.schema.query[rootField.fieldName];
    if (!resolver) {
      throw new Error(`unknown subscription field "${rootField.fieldName}"`);
    }

    const request = new ScopedRequest(options.signal);
    const errors: FieldError[] = [];
    const handle = new SubscriptionHandle(request, connection);

    const sourceIterable = (await resolver({
      path: [rootField.responseKey],
      fieldName: rootField.fieldName,
      responseKey: rootField.responseKey,
      source: null,
      request,
    })) as unknown;

    if (!isAsyncIterable(sourceIterable)) {
      request.end();
      throw new Error(
        `subscription field "${rootField.fieldName}" must return an async iterable`,
      );
    }

    handle.start(sourceIterable, (payload) =>
      this.runSelectionSet(
        rootField.selections,
        payload,
        undefined,
        [rootField.responseKey],
        request,
        errors,
      ),
    );
    return handle;
  }

  private async runSelectionSet(
    selections: ReadonlyArray<SelectionNode>,
    source: JSONObject | null,
    resolvers: { readonly [fieldName: string]: FieldResolver } | undefined,
    path: ReadonlyArray<string | number>,
    request: RequestScope,
    errors: FieldError[],
  ): Promise<JSONObject> {
    // 两阶段执行：先让同一选择集内所有字段解析器在同一个微任务中启动，
    // 它们内部发起的 load 会全部进入同一个批处理桶；再统一等待。
    // 闸门保证即便父值来自异步解析器，兄弟字段也不会因微任务链串行启动
    // 而被拆到不同的下游趟次。
    await microtaskGate();
    const tasks = selections.map((selection) =>
      this.startField(
        selection,
        source,
        resolvers,
        path,
        request,
        errors,
      ),
    );
    const entries = await Promise.all(tasks);
    const result: JSONObject = {};
    for (const [index, selection] of selections.entries()) {
      // 响应键严格使用别名/字段名，逐键写入，天然一一对应。
      result[selection.responseKey] = entries[index] ?? null;
    }
    return result;
  }

  private startField(
    selection: SelectionNode,
    source: JSONObject | null,
    resolvers: { readonly [fieldName: string]: FieldResolver } | undefined,
    path: ReadonlyArray<string | number>,
    request: RequestScope,
    errors: FieldError[],
  ): Promise<JSONValue> {
    const fieldPath = [...path, selection.responseKey];
    const effectiveResolvers =
      resolvers ?? this.typeConfig(source)?.fields;
    const resolver = effectiveResolvers?.[selection.fieldName];
    if (!resolver) {
      errors.push({
        message: `cannot resolve field "${selection.fieldName}"`,
        path: fieldPath,
      });
      return Promise.resolve(null);
    }

    const context: FieldContext = {
      path: fieldPath,
      fieldName: selection.fieldName,
      responseKey: selection.responseKey,
      source,
      request,
    };

    // 解析器在同一微任务内调用，其内部发起的 load 共享同一个批处理桶。
    return Promise.resolve()
      .then(() => resolver(context))
      .then((raw) => {
        if (selection.selections.length === 0) {
          return raw;
        }
        return this.completeValue(
          selection,
          raw,
          fieldPath,
          request,
          errors,
        );
      })
      .catch((error: unknown) => {
        // 单字段抛错不扩散：该字段置 null，其它字段照常。
        errors.push({ message: errorMessage(error), path: fieldPath });
        return null;
      });
  }

  private completeValue(
    selection: SelectionNode,
    raw: JSONValue,
    path: ReadonlyArray<string | number>,
    request: RequestScope,
    errors: FieldError[],
  ): Promise<JSONValue> | JSONValue {
    if (raw === null || raw === undefined) {
      return null;
    }
    if (Array.isArray(raw)) {
      return Promise.all(
        raw.map((item, index) =>
          this.completeValue(
            selection,
            item,
            [...path, index],
            request,
            errors,
          ),
        ),
      );
    }
    if (typeof raw !== 'object') {
      errors.push({
        message: `field "${selection.fieldName}" expects a selection set but resolved to ${typeof raw}`,
        path,
      });
      return null;
    }
    const object = raw as JSONObject;
    const typeConfig = this.typeConfig(object);
    return this.runSelectionSet(
      selection.selections,
      object,
      typeConfig?.fields,
      path,
      request,
      errors,
    ).then((projected) => {
      // 保留类型标签，供更外层（如订阅事件投影）继续下钻选择集。
      if (typeof object[OBJECT_TYPE_TAG] === 'string') {
        projected[OBJECT_TYPE_TAG] = object[OBJECT_TYPE_TAG];
      }
      return projected;
    });
  }

  private typeConfig(object: JSONObject | null): ObjectTypeConfig | undefined {
    const typeName = object?.[OBJECT_TYPE_TAG];
    if (typeof typeName !== 'string') {
      return undefined;
    }
    return this.schema.types[typeName];
  }
}

/**
 * 订阅句柄：连接关闭或主动 unsubscribe 后停止迭代、释放请求作用域，
 * 绝不向已断开的连接继续推送。
 */
export class SubscriptionHandle {
  private readonly controller = new AbortController();
  private closed = false;
  private delivery: Promise<void> = Promise.resolve();

  constructor(
    private readonly request: ScopedRequest,
    private readonly connection: ClientConnection,
  ) {
    this.controller.signal.addEventListener(
      'abort',
      () => this.cleanup(),
      { once: true },
    );
  }

  start(
    iterable: AsyncIterable<JSONObject>,
    project: (payload: JSONObject) => Promise<JSONObject>,
  ): void {
    this.delivery = this.pump(iterable, project);
  }

  private async pump(
    iterable: AsyncIterable<JSONObject>,
    project: (payload: JSONObject) => Promise<JSONObject>,
  ): Promise<void> {
    const iterator = iterable[Symbol.asyncIterator]();
    try {
      while (!this.controller.signal.aborted) {
        const iteration = await iterator.next();
        if (iteration.done) {
          break;
        }
        // 连接已断开：停止读取、不再推送，也不再执行任何下游加载。
        if (!this.connection.open || this.controller.signal.aborted) {
          break;
        }
        const event = await project(iteration.value);
        if (!this.connection.open || this.controller.signal.aborted) {
          break;
        }
        this.connection.send({ data: stripInternalTag(event) });
      }
    } finally {
      await iterator.return?.().catch(() => undefined);
      this.cleanup();
    }
  }

  unsubscribe(): void {
    if (!this.closed) {
      this.controller.abort();
    }
  }

  get done(): Promise<void> {
    return this.delivery;
  }

  private cleanup(): void {
    if (this.closed) {
      return;
    }
    this.closed = true;
    this.request.end();
  }
}

function isAsyncIterable(value: unknown): value is AsyncIterable<JSONObject> {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as { [Symbol.asyncIterator]?: unknown })[
      Symbol.asyncIterator
    ] === 'function'
  );
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}

function microtaskGate(): Promise<void> {
  return Promise.resolve();
}

function stripInternalTag(value: JSONValue): JSONValue {
  if (Array.isArray(value)) {
    return value.map(stripInternalTag);
  }
  if (value && typeof value === 'object') {
    const result: JSONObject = {};
    for (const [key, item] of Object.entries(value)) {
      if (key !== OBJECT_TYPE_TAG) {
        result[key] = stripInternalTag(item);
      }
    }
    return result;
  }
  return value;
}
