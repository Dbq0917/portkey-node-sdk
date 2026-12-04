import { Portkey } from '../src';
import { APIUserAbortError } from '../src/error';
import { Stream } from '../src/streaming';

function chunkedSSEResponse(chunks: Array<Uint8Array | Buffer>): Response {
  const stream = new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) {
        controller.enqueue(chunk);
      }
      controller.close();
    },
  });

  return new Response(stream, {
    headers: { 'content-type': 'text/event-stream' },
  });
}

describe('Streaming chat completions', () => {
  test('reassembles a multi-byte character split across chunks', async () => {
    const payload =
      'data: {"choices":[{"index":0,"delta":{"content":"Café 日本"}}]}\n\n' +
      'data: [DONE]\n\n';
    const bytes = new TextEncoder().encode(payload);
    const cut = bytes.indexOf(0xe6) + 1;

    const stream = new Stream<any>(
      chunkedSSEResponse([bytes.slice(0, cut), bytes.slice(cut)])
    );

    const parts: string[] = [];
    for await (const chunk of stream) {
      parts.push(chunk.choices[0].delta.content);
    }

    expect(parts.join('')).toBe('Café 日本');
  });

  test('reassembles a 4-byte character split across Buffer chunks', async () => {
    const payload =
      'data: {"choices":[{"index":0,"delta":{"content":"😀"}}]}\n\n' +
      'data: [DONE]\n\n';
    const buffer = Buffer.from(payload, 'utf8');
    const emojiStart = buffer.indexOf(0xf0);

    const stream = new Stream<any>(
      chunkedSSEResponse([
        buffer.subarray(0, emojiStart + 1),
        buffer.subarray(emojiStart + 1, emojiStart + 2),
        buffer.subarray(emojiStart + 2, emojiStart + 3),
        buffer.subarray(emojiStart + 3),
      ])
    );

    const parts: string[] = [];
    for await (const chunk of stream) {
      parts.push(chunk.choices[0].delta.content);
    }

    expect(parts.join('')).toBe('😀');
  });

  test('stops reading as soon as the caller aborts', async () => {
    const payload =
      'data: {"choices":[{"index":0,"delta":{"content":"first"}}]}\n\n';
    const cancel = jest.fn();
    const body = new ReadableStream<Uint8Array>({
      start(controller) {
        controller.enqueue(new TextEncoder().encode(payload));
      },
      cancel,
    });
    const abortController = new AbortController();
    const stream = new Stream<any>(
      new Response(body, {
        headers: { 'content-type': 'text/event-stream' },
      }),
      abortController.signal
    );
    const iterator = stream[Symbol.asyncIterator]();

    const first = await iterator.next();
    expect(first.value.choices[0].delta.content).toBe('first');

    abortController.abort();
    const next = await iterator.next();

    expect(next.done).toBe(true);
    expect(cancel).toHaveBeenCalled();
  });
});

describe('Request retry and cancellation', () => {
  const originalFetch = global.fetch;

  afterEach(() => {
    global.fetch = originalFetch;
  });

  test('decodes a completed answer split across transport chunks', async () => {
    const payload =
      'data: {"choices":[{"index":0,"delta":{"content":"Café 日本 😀"}}]}\n\n' +
      'data: [DONE]\n\n';
    const bytes = new TextEncoder().encode(payload);
    const cut = bytes.indexOf(0xe6) + 1;
    const fetchMock = jest.fn(async () =>
      chunkedSSEResponse([bytes.slice(0, cut), bytes.slice(cut)])
    );
    global.fetch = fetchMock as any;
    const client = new Portkey({
      apiKey: 'test-key',
      baseURL: 'http://localhost:1234',
    });

    const stream = await client.chat.completions.create({
      model: 'test-model',
      messages: [{ role: 'user', content: 'hello' }],
      stream: true,
    });
    const parts: string[] = [];
    for await (const chunk of stream) {
      parts.push((chunk as any).choices[0].delta.content);
    }

    expect(parts.join('')).toBe('Café 日本 😀');
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  test('forwards the caller signal to fetch and does not retry an abort', async () => {
    const abortController = new AbortController();
    let requestSignal: AbortSignal | null | undefined;
    const fetchMock = jest.fn(
      (_url: string, init?: RequestInit) =>
        new Promise<Response>((_resolve, reject) => {
          requestSignal = init?.signal;
          init?.signal?.addEventListener('abort', () => {
            const error = new Error('The operation was aborted.');
            error.name = 'AbortError';
            reject(error);
          });
        })
    );
    global.fetch = fetchMock as any;
    const client = new Portkey({
      apiKey: 'test-key',
      baseURL: 'http://localhost:1234',
    });

    const promise = client._post('/v1/chat/completions', {
      body: { model: 'test-model' },
      signal: abortController.signal,
    });
    abortController.abort();

    await expect(promise).rejects.toBeInstanceOf(APIUserAbortError);
    expect(requestSignal).toBe(abortController.signal);
    expect(fetchMock).toHaveBeenCalledTimes(1);
  });

  test('retries a transient transport failure', async () => {
    const fetchMock = jest
      .fn()
      .mockRejectedValueOnce(new Error('socket hang up'))
      .mockResolvedValueOnce(
        new Response(JSON.stringify({ ok: true }), {
          status: 200,
          headers: { 'content-type': 'application/json' },
        })
      );
    global.fetch = fetchMock as any;
    const client = new Portkey({
      apiKey: 'test-key',
      baseURL: 'http://localhost:1234',
    });

    const response = await client._post('/v1/chat/completions', {
      body: { model: 'test-model' },
    });

    expect(response).toMatchObject({ ok: true });
    expect(fetchMock).toHaveBeenCalledTimes(2);
  });
});
