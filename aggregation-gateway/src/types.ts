/**
 * 接口聚合网关的核心类型定义。
 *
 * 设计目标：
 * - 同一条请求内，对同一个下游关联对象只取一次（请求级去重 + 同 tick 批处理）。
 * - 每个字段独立容错，单个字段抛错只让该字段变成 null，其它字段照常返回。
 * - 别名（alias）与字段严格一一对应，响应键永远使用别名或字段名。
 */

export type JSONValue =
  | string
  | number
  | boolean
  | null
  | JSONObject
  | JSONValue[];

export interface JSONObject {
  [key: string]: JSONValue;
}

/** 查询 AST：一条 operation 由若干选择组成。 */
export interface SelectionNode {
  /** 响应里使用的键：显式别名优先，否则就是字段名。 */
  readonly responseKey: string;
  /** schema 中真实的字段名（永远不会被别名污染）。 */
  readonly fieldName: string;
  /** 选择的嵌套字段；叶子字段为空数组。 */
  readonly selections: ReadonlyArray<SelectionNode>;
}

export interface OperationNode {
  readonly kind: 'query' | 'subscription';
  readonly selections: ReadonlyArray<SelectionNode>;
}

/**
 * 下游关联加载器：一次接收当前 tick 内收集到的整批 key。
 * 同一个请求里同一个 (loader, key) 只会真正调用一次。
 */
export type BatchLoader<K, V> = (
  keys: ReadonlyArray<K>,
) => ReadonlyArray<V | Error> | Promise<ReadonlyArray<V | Error>>;

export interface FieldContext {
  /** 当前字段在整条查询中的路径（响应键序列），便于日志定位。 */
  readonly path: ReadonlyArray<string | number>;
  /** 当前字段的真实字段名（不含别名）。 */
  readonly fieldName: string;
  /** 当前字段在响应中对应的键（别名或字段名）。 */
  readonly responseKey: string;
  /** 祖先对象，根字段执行时为 null。 */
  readonly source: JSONObject | null;
  /** 请求级共享上下文（请求结束即释放，不跨请求残留）。 */
  readonly request: RequestScope;
}

/** 字段解析器：返回标量、对象、对象数组，或通过 request.load 触发下游加载。 */
export type FieldResolver = (
  context: FieldContext,
) => JSONValue | Promise<JSONValue>;

export interface ObjectTypeConfig {
  readonly name: string;
  readonly fields: {
    readonly [fieldName: string]: FieldResolver;
  };
}

export interface SchemaConfig {
  readonly query: {
    readonly [fieldName: string]: FieldResolver;
  };
  readonly types: {
    readonly [typeName: string]: ObjectTypeConfig;
  };
}

export interface FieldError {
  readonly message: string;
  readonly path: ReadonlyArray<string | number>;
}

export interface ExecutionResult {
  data: JSONObject;
  errors: FieldError[];
}

/** 一个可写的客户端连接抽象，订阅事件往这里推。 */
export interface ClientConnection {
  readonly open: boolean;
  send(event: JSONObject): void;
}

/**
 * 请求级作用域：承载去重缓存与批处理桶。
 * 每条请求独立创建、请求结束后整体丢弃，绝不跨请求复用。
 */
export interface RequestScope {
  readonly signal: AbortSignal;
  readonly ended: boolean;
  /**
   * 加载关联对象。同一请求内同一 loader 的同一 key 只会请求下游一次；
   * 同一 tick 内的多个 key 合并成一次批量调用。
   */
  load<K extends string | number, V>(
    loader: BatchLoader<K, V>,
    key: K,
  ): Promise<V>;
  /** 请求结束（含 abort）后释放所有缓存与待处理批次。 */
  end(): void;
}
