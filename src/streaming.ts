import { Fetch } from './baseClient';
import { APIError } from './error';
import { RequestContext } from './requestContext';

type Bytes = string | ArrayBuffer | Uint8Array | Buffer | null | undefined;

type ServerSentEvent = {
  event: string | null;
  data: string;
  raw: string[];
};

export const safeJSON = (text: string) => {
  try {
    return JSON.parse(text);
  } catch (err) {
    return undefined;
  }
};

export const createResponseHeaders = (
  headers: Awaited<ReturnType<Fetch>>['headers']
): Record<string, string> => {
  return new Proxy(
    Object.fromEntries(
      // @ts-ignore
      headers.entries()
    ),
    {
      get(target, name) {
        const key = name.toString();
        return target[key.toLowerCase()] || target[key];
      },
    }
  );
};

export class Stream<Item> implements AsyncIterable<Item> {
  readonly controller: AbortController;

  private response: Response;
  private decoder: SSEDecoder;
  private context: RequestContext;
  private bodyAbortListener: (() => void) | undefined;

  constructor(
    response: Response,
    context?: RequestContext | AbortSignal | null
  ) {
    this.response = response;
    this.decoder = new SSEDecoder();
    this.context =
      context instanceof RequestContext
        ? context
        : new RequestContext(context as AbortSignal | null | undefined);
    this.controller = this.context.controller;
    this.bodyAbortListener = () => {
      void cancelStreamBody(this.response);
    };
    if (this.context.signal.aborted) {
      this.bodyAbortListener();
    } else {
      this.context.signal.addEventListener('abort', this.bodyAbortListener, {
        once: true,
      });
    }
  }

  private removeBodyAbortListener(): void {
    if (this.bodyAbortListener) {
      this.context.signal.removeEventListener('abort', this.bodyAbortListener);
      this.bodyAbortListener = undefined;
    }
  }

  private async *iterMessages(): AsyncGenerator<
    ServerSentEvent,
    void,
    unknown
  > {
    if (!this.response.body) {
      throw new Error('Attempted to iterate over a response with no body');
    }
    const lineDecoder = new LineDecoder();

    const iter = readableStreamAsyncIterable<Bytes>(
      this.response.body,
      this.context.signal
    );
    try {
      for await (const chunk of iter) {
        if (this.context.signal.aborted) return;
        for (const line of lineDecoder.decode(chunk)) {
          if (this.context.signal.aborted) return;
          const sse = this.decoder.decode(line);
          if (sse) yield sse;
        }
      }

      if (this.context.signal.aborted) return;
      for (const line of lineDecoder.flush()) {
        if (this.context.signal.aborted) return;
        const sse = this.decoder.decode(line);
        if (sse) yield sse;
      }
    } catch (error) {
      if (this.context.signal.aborted) return;
      throw error;
    } finally {
      await iter.return?.();
      this.removeBodyAbortListener();
      this.context.dispose();
    }
  }

  async *[Symbol.asyncIterator](): AsyncIterator<Item, any, undefined> {
    let completed = false;
    try {
      for await (const sse of this.iterMessages()) {
        if (sse.data.startsWith('[DONE]')) {
          continue;
        }
        if (sse.event === null) {
          try {
            yield JSON.parse(sse.data);
          } catch (e) {
            console.error('Could not parse message into JSON:', sse.data);
            console.error('From chunk:', sse.raw);
            throw e;
          }
        }

        if (sse.event === 'ping') {
          continue;
        }

        if (sse.event === 'error') {
          let errorData: any;
          try {
            errorData = JSON.parse(sse.data);
          } catch (e) {
            console.error('Could not parse message into JSON:', sse.data);
            console.error('From chunk:', sse.raw);
            throw new APIError(
              undefined,
              undefined,
              'Unknown error',
              undefined
            );
          }

          throw new APIError(
            undefined,
            errorData,
            errorData.message,
            undefined
          );
        }
      }
      completed = true;
    } catch (e) {
      if (
        this.context.signal.aborted ||
        (e instanceof Error && e.name === 'AbortError')
      ) {
        return;
      }
      throw e;
    } finally {
      if (!completed && !this.context.signal.aborted) {
        this.context.abort('transport');
      }
    }
  }
}

class SSEDecoder {
  private data: string[];
  private event: string | null;
  private chunks: string[];

  constructor() {
    this.event = null;
    this.data = [];
    this.chunks = [];
  }

  decode(line: string) {
    if (line.endsWith('\r')) {
      line = line.substring(0, line.length - 1);
    }

    if (!line) {
      // empty line and we didn't previously encounter any messages
      if (!this.event && !this.data.length) return null;

      const sse: ServerSentEvent = {
        event: this.event,
        data: this.data.join('\n'),
        raw: this.chunks,
      };

      this.event = null;
      this.data = [];
      this.chunks = [];

      return sse;
    }

    this.chunks.push(line);

    if (line.startsWith(':')) {
      return null;
    }

    let [fieldname, _, value] = partition(line, ':');

    if (value.startsWith(' ')) {
      value = value.substring(1);
    }

    if (fieldname === 'event') {
      this.event = value;
    } else if (fieldname === 'data') {
      this.data.push(value);
    }

    return null;
  }
}

/**
 * A re-implementation of httpx's `LineDecoder` in Python that handles incrementally
 * reading lines from text.
 *
 * https://github.com/encode/httpx/blob/920333ea98118e9cf617f246905d7b202510941c/httpx/_decoders.py#L258
 */
export class LineDecoder {
  // prettier-ignore
  static NEWLINE_CHARS = new Set(["\n", "\r", "\x0b", "\x0c", "\x1c", "\x1d", "\x1e", "\x85", "\u2028", "\u2029"]);
  static NEWLINE_REGEXP = /\r\n|[\n\r\x0b\x0c\x1c\x1d\x1e\x85\u2028\u2029]/g;

  buffer: string[];
  trailingCR: boolean;
  textDecoder: any; // TextDecoder found in browsers; not typed to avoid pulling in either "dom" or "node" types.

  constructor() {
    this.buffer = [];
    this.trailingCR = false;
  }

  decode(chunk: Bytes): string[] {
    let text = this.decodeText(chunk);

    if (this.trailingCR) {
      text = '\r' + text;
      this.trailingCR = false;
    }
    if (text.endsWith('\r')) {
      this.trailingCR = true;
      text = text.slice(0, -1);
    }

    if (!text) {
      return [];
    }

    const trailingNewline = LineDecoder.NEWLINE_CHARS.has(
      text[text.length - 1] || ''
    );
    let lines = text.split(LineDecoder.NEWLINE_REGEXP);

    if (lines.length === 1 && !trailingNewline) {
      this.buffer.push(lines[0]!);
      return [];
    }

    if (this.buffer.length > 0) {
      lines = [this.buffer.join('') + lines[0], ...lines.slice(1)];
      this.buffer = [];
    }

    if (!trailingNewline) {
      this.buffer = [lines.pop() || ''];
    }

    return lines;
  }

  decodeText(bytes: Bytes): string {
    if (bytes == null) return '';
    if (typeof bytes === 'string') {
      const trailing = this.textDecoder ? this.textDecoder.decode() : '';
      return trailing + bytes;
    }

    // Keep a single decoder instance per stream so that a multi-byte UTF-8
    // character split across two chunks is completed by the next chunk.
    if (typeof TextDecoder !== 'undefined') {
      if (bytes instanceof Uint8Array || bytes instanceof ArrayBuffer) {
        this.textDecoder ??= new TextDecoder('utf8');
        return this.textDecoder.decode(bytes, { stream: true });
      }

      throw new Error(
        `Unexpected: received non-Uint8Array/ArrayBuffer (${
          (bytes as any).constructor.name
        }) in a web platform. Please report this error.`
      );
    }

    // Node without a global TextDecoder: Buffer can only decode full chunks.
    if (typeof Buffer !== 'undefined') {
      if (bytes instanceof Buffer) {
        return bytes.toString();
      }
      if (bytes instanceof Uint8Array) {
        return Buffer.from(bytes).toString();
      }

      throw new Error(
        `Unexpected: received non-Uint8Array (${bytes.constructor.name}) stream chunk in an environment with a global "Buffer" defined, which this library assumes to be Node. Please report this error.`
      );
    }

    throw new Error(
      'Unexpected: neither Buffer nor TextDecoder are available as globals. Please report this error.'
    );
  }

  flush(): string[] {
    if (this.textDecoder) {
      const trailing = this.textDecoder.decode();
      if (trailing) {
        this.buffer.push(trailing);
      }
    }

    if (!this.buffer.length && !this.trailingCR) {
      return [];
    }

    const lines = [this.buffer.join('')];
    this.buffer = [];
    this.trailingCR = false;
    return lines;
  }
}

function partition(str: string, delimiter: string): [string, string, string] {
  const index = str.indexOf(delimiter);
  if (index !== -1) {
    return [
      str.substring(0, index),
      delimiter,
      str.substring(index + delimiter.length),
    ];
  }

  return [str, '', ''];
}

async function cancelStreamBody(response: Response): Promise<void> {
  try {
    await response.body?.cancel();
  } catch {
    // The body may already be locked by the stream reader.
  }
}

/**
 * Most browsers don't yet have async iterable support for ReadableStream,
 * and Node has a very different way of reading bytes from its "ReadableStream".
 *
 * This polyfill was pulled from https://github.com/MattiasBuelens/web-streams-polyfill/pull/122#issuecomment-1627354490
 */
function readableStreamAsyncIterable<T>(
  stream: any,
  signal?: AbortSignal
): AsyncIterableIterator<T> {
  const doneResult: IteratorResult<T, undefined> = {
    done: true,
    value: undefined,
  };

  if (stream && typeof stream.getReader === 'function') {
    const reader = stream.getReader();
    let released = false;
    let closed = false;
    let cancellation: Promise<unknown> | undefined;
    let abortResolve: (() => void) | undefined;
    const abortPromise = new Promise<void>((resolve) => {
      abortResolve = resolve;
    });

    const release = () => {
      if (released) return;
      released = true;
      try {
        reader.releaseLock();
      } catch {
        // The reader may already have been released by the stream.
      }
    };

    const cancel = () => {
      if (closed) {
        release();
        return Promise.resolve();
      }
      if (!cancellation) {
        try {
          cancellation = Promise.resolve(reader.cancel()).then(
            () => undefined,
            () => undefined
          );
        } catch {
          cancellation = Promise.resolve();
        }
      }
      return cancellation;
    };

    const onAbort = () => {
      void cancel();
      release();
      abortResolve?.();
      abortResolve = undefined;
    };
    const removeAbortListener = () => {
      if (signal) signal.removeEventListener('abort', onAbort);
    };

    if (signal) {
      if (signal.aborted) {
        onAbort();
      } else {
        signal.addEventListener('abort', onAbort, { once: true });
        if (signal.aborted) onAbort();
      }
    }

    return {
      async next() {
        if (signal?.aborted) {
          void cancel();
          release();
          return doneResult;
        }

        try {
          const result: any = await Promise.race([
            reader.read().then((value: any) => ({ type: 'read', value })),
            abortPromise.then(() => ({ type: 'abort' })),
          ]);

          if (result.type === 'abort' || signal?.aborted) {
            void cancel();
            release();
            return doneResult;
          }

          const value = result.value;
          if (value?.done) {
            closed = true;
            removeAbortListener();
            release();
          }
          return value;
        } catch (error) {
          removeAbortListener();
          if (signal?.aborted) {
            void cancel();
            release();
            return doneResult;
          }
          release();
          throw error;
        }
      },
      async return() {
        removeAbortListener();
        const pendingCancellation = cancel();
        if (!signal?.aborted) {
          await pendingCancellation;
        }
        release();
        return doneResult;
      },
      [Symbol.asyncIterator]() {
        return this;
      },
    };
  }

  const iterator = stream[Symbol.asyncIterator]();
  let abortResolve: (() => void) | undefined;
  const abortPromise = new Promise<void>((resolve) => {
    abortResolve = resolve;
  });
  const removeAbortListener = () => {
    if (signal) signal.removeEventListener('abort', onAbort);
  };
  const onAbort = () => {
    try {
      const returned = iterator.return?.();
      if (returned) {
        Promise.resolve(returned).catch(() => undefined);
      }
    } catch {
      // The stream is being torn down; there is nothing else to clean up.
    }
    abortResolve?.();
    abortResolve = undefined;
  };

  if (signal) {
    if (signal.aborted) {
      onAbort();
    } else {
      signal.addEventListener('abort', onAbort, { once: true });
      if (signal.aborted) onAbort();
    }
  }

  return {
    async next() {
      if (signal?.aborted) return doneResult;
      try {
        const result: any = await Promise.race([
          iterator.next().then((value: any) => ({ type: 'read', value })),
          abortPromise.then(() => ({ type: 'abort' })),
        ]);
        if (result.type === 'abort' || signal?.aborted) {
          return doneResult;
        }
        if (result.value?.done) removeAbortListener();
        return result.value;
      } catch (error) {
        removeAbortListener();
        if (signal?.aborted) return doneResult;
        throw error;
      }
    },
    async return() {
      removeAbortListener();
      const returned = iterator.return?.();
      if (!signal?.aborted) {
        await returned;
      }
      return doneResult;
    },
    [Symbol.asyncIterator]() {
      return this;
    },
  };
}
