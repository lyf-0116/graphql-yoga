import type { OperationNode, SelectionNode } from './types.ts';

interface Token {
  readonly kind: 'name' | 'brace' | 'paren' | 'colon';
  readonly value: string;
  readonly position: number;
}

const NAME_PATTERN = /[A-Za-z_][A-Za-z0-9_]*/y;

/**
 * 解析 GraphQL 子集查询：
 *   [query|subscription] { field(alias: 别名) { 嵌套选择 } }
 *
 * 关键点：responseKey 取别名、fieldName 始终保留真实字段名，
 * 从解析阶段就杜绝别名串字段的可能。
 */
export function parseOperation(text: string): OperationNode {
  const parser = new Parser(text);
  return parser.parseOperation();
}

class Parser {
  private readonly tokens: Token[];
  private index = 0;

  constructor(private readonly text: string) {
    this.tokens = tokenize(text);
  }

  parseOperation(): OperationNode {
    let kind: OperationNode['kind'] = 'query';
    const first = this.peek();
    if (first?.kind === 'name') {
      if (first.value === 'query' || first.value === 'subscription') {
        kind = first.value as OperationNode['kind'];
        this.advance();
        this.skipOperationHeader();
      }
    }
    const selections = this.parseSelectionSet();
    if (this.peek()) {
      throw this.syntaxError(`unexpected token "${this.peek()!.value}"`);
    }
    return { kind, selections };
  }

  /** 跳过 operation 名称与变量声明等本网关不支持的头部。 */
  private skipOperationHeader(): void {
    const next = this.peek();
    if (next?.kind === 'name') {
      this.advance();
    }
    if (this.peek()?.value === '(') {
      let depth = 0;
      do {
        const token = this.advance();
        if (token.value === '(') {
          depth += 1;
        } else if (token.value === ')') {
          depth -= 1;
        }
      } while (depth > 0);
    }
  }

  private parseSelectionSet(): SelectionNode[] {
    this.expect('{');
    const selections: SelectionNode[] = [];
    while (this.peek()?.value !== '}') {
      if (!this.peek()) {
        throw this.syntaxError('unterminated selection set');
      }
      selections.push(this.parseField());
    }
    this.expect('}');
    return selections;
  }

  private parseField(): SelectionNode {
    const firstName = this.expectName('field or alias');
    let fieldName = firstName;
    let responseKey = firstName;
    if (this.peek()?.value === ':') {
      this.advance();
      fieldName = this.expectName('field name after alias');
    }
    this.skipArguments();
    const selections = this.peek()?.value === '{' ? this.parseSelectionSet() : [];
    return { responseKey, fieldName, selections };
  }

  /** 跳过参数列表（本网关按 schema 解析器取数，参数不参与执行）。 */
  private skipArguments(): void {
    if (this.peek()?.value !== '(') {
      return;
    }
    let depth = 0;
    do {
      const token = this.advance();
      if (token.value === '(') {
        depth += 1;
      } else if (token.value === ')') {
        depth -= 1;
      }
    } while (depth > 0);
  }

  private peek(): Token | undefined {
    return this.tokens[this.index];
  }

  private advance(): Token {
    const token = this.tokens[this.index];
    if (!token) {
      throw this.syntaxError('unexpected end of query');
    }
    this.index += 1;
    return token;
  }

  private expect(value: string): Token {
    const token = this.advance();
    if (token.value !== value) {
      throw this.syntaxError(`expected "${value}" but found "${token.value}"`);
    }
    return token;
  }

  private expectName(what: string): string {
    const token = this.advance();
    if (token.kind !== 'name') {
      throw this.syntaxError(`expected ${what} but found "${token.value}"`);
    }
    return token.value;
  }

  private syntaxError(message: string): Error {
    const token = this.peek();
    const position = token?.position ?? this.text.length;
    return new Error(`Syntax error at position ${position}: ${message}`);
  }
}

function tokenize(text: string): Token[] {
  const tokens: Token[] = [];
  let cursor = 0;
  while (cursor < text.length) {
    const char = text[cursor];
    if (char === ' ' || char === '\t' || char === '\n' || char === '\r') {
      cursor += 1;
      continue;
    }
    if (char === '#') {
      while (cursor < text.length && text[cursor] !== '\n') {
        cursor += 1;
      }
      continue;
    }
    NAME_PATTERN.lastIndex = cursor;
    const match = NAME_PATTERN.exec(text);
    if (match) {
      tokens.push({
        kind: 'name',
        value: match[0],
        position: cursor,
      });
      cursor = NAME_PATTERN.lastIndex;
      continue;
    }
    if (char === '{' || char === '}' || char === '(' || char === ')') {
      tokens.push({
        kind: char === '{' || char === '}' ? 'brace' : 'paren',
        value: char,
        position: cursor,
      });
      cursor += 1;
      continue;
    }
    if (char === ':') {
      tokens.push({ kind: 'colon', value: char, position: cursor });
      cursor += 1;
      continue;
    }
    throw new Error(`Syntax error at position ${cursor}: unexpected "${char}"`);
  }
  return tokens;
}
