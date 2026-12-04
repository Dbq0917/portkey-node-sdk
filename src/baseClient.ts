import KeepAliveAgent from 'agentkeepalive';
import type { Agent } from 'node:http';
import {
  APIResponseType,
  ApiClientInterface,
  Headers,
} from './_types/generalTypes';
import { createHeaders } from './apis';
import { PORTKEY_HEADER_PREFIX } from './constants';
import {
  APIConnectionError,
  APIConnectionTimeoutError,
  APIError,
  APIUserAbortError,
} from './error';
import { Stream, createResponseHeaders, safeJSON } from './streaming';
import { castToError, getPlatformProperties, parseBody } from './utils';
import { VERSION } from './version';
import { RequestContext } from './requestContext';
const defaultHttpAgent: Agent = new KeepAliveAgent({
  keepAlive: true,
  timeout: 5 * 60 * 1000,
});

function getFetch(): Fetch {
  if (typeof window !== 'undefined' && window.fetch) {
    return window.fetch.bind(window);
  }
  if (typeof global !== 'undefined' && global.fetch) {
    return global.fetch.bind(global);
  }
  if (typeof fetch !== 'undefined') {
    return fetch.bind(globalThis);
  }
  throw new Error('Fetch is not available in this environment');
}

export type Fetch = (url: string, init?: RequestInit) => Promise<Response>;

export type HTTPMethod = 'post' | 'get' | 'put' | 'delete';

export type FinalRequestOptions = RequestOptions & {
  method: HTTPMethod;
  path: string;
};

export type RequestOptions = {
  method?: HTTPMethod;
  path?: string;
  query?: Record<string, any> | undefined;
  body?: Record<string, any> | undefined;
  headers?: Headers | undefined;
  httpAgent?: Agent;
  stream?: boolean | undefined;
  signal?: AbortSignal | undefined | null;
  extraHeaders?: Record<string, string>;
};

type APIResponseProps = {
  response: Response;
  options: FinalRequestOptions;
  responseHeaders: globalThis.Headers;
  context?: RequestContext;
};

type PromiseOrValue<T> = T | Promise<T>;

async function defaultParseResponse<T>(props: APIResponseProps): Promise<T> {
  const { response } = props;
  if (props.options.stream) {
    return new Stream(response, props.context) as any;
  }

  const contentType = response.headers.get('content-type');
  if (contentType?.includes('application/json')) {
    const headers = defaultParseHeaders(props);
    const json = {
      ...((await response.json()) as any),
      getHeaders: () => headers,
    };

    props.context?.dispose();
    return json as T;
  }

  const text = await response.text();
  props.context?.dispose();
  return text as any as T;
}

function defaultParseHeaders(props: APIResponseProps): Record<string, string> {
  const { responseHeaders } = props;
  const parsedHeaders = createResponseHeaders(responseHeaders);
  const prefix = PORTKEY_HEADER_PREFIX;
  const filteredHeaders = Object.entries(parsedHeaders)
    .filter(([key, _]) => key.startsWith(prefix)) // eslint-disable-line @typescript-eslint/no-unused-vars
    .map(([key, value]) => [key.replace(prefix, ''), value]);
  return Object.fromEntries(filteredHeaders);
}

async function cancelResponseBody(response: Response): Promise<void> {
  try {
    await response.body?.cancel();
  } catch {
    // The body may already be closed, errored, or locked by a reader.
  }
}

export class APIPromise<T> extends Promise<T> {
  private parsedPromise: Promise<T> | undefined;

  constructor(
    private responsePromise: Promise<APIResponseProps>,
    private parseResponse: (
      props: APIResponseProps
    ) => PromiseOrValue<T> = defaultParseResponse
  ) {
    super((resolve) => {
      // this is maybe a bit weird but this has to be a no-op to not implicitly
      // parse the response body; instead .then, .catch, .finally are overridden
      // to parse the response
      resolve(null as any);
    });
  }

  private parse(): Promise<T> {
    if (!this.parsedPromise) {
      this.parsedPromise = this.responsePromise.then(this.parseResponse);
    }
    return this.parsedPromise;
  }

  override then<TResult1 = T, TResult2 = never>(
    onfulfilled?:
      | ((value: T) => TResult1 | PromiseLike<TResult1>)
      | undefined
      | null,
    onrejected?:
      | ((reason: any) => TResult2 | PromiseLike<TResult2>)
      | undefined
      | null
  ): Promise<TResult1 | TResult2> {
    return this.parse().then(onfulfilled, onrejected);
  }

  override catch<TResult = never>(
    onrejected?:
      | ((reason: any) => TResult | PromiseLike<TResult>)
      | undefined
      | null
  ): Promise<T | TResult> {
    return this.parse().catch(onrejected);
  }

  override finally(onfinally?: (() => void) | undefined | null): Promise<T> {
    return this.parse().finally(onfinally);
  }
}

export abstract class ApiClient {
  apiKey: string | null;
  baseURL: string;
  customHeaders: Record<string, string>;
  responseHeaders: Record<string, string>;
  portkeyHeaders: Record<string, string>;
  maxRetries = 1;

  private fetch: Fetch;
  constructor({
    apiKey,
    baseURL,
    config,
    virtualKey,
    traceID,
    metadata,
    provider,
    Authorization,
    cacheForceRefresh,
    debug,
    customHost,
    openaiProject,
    openaiOrganization,
    awsSecretAccessKey,
    awsAccessKeyId,
    awsSessionToken,
    awsRegion,
    vertexProjectId,
    vertexRegion,
    workersAiAccountId,
    azureResourceName,
    azureDeploymentId,
    azureApiVersion,
    azureEndpointName,
    huggingfaceBaseUrl,
    forwardHeaders,
    cacheNamespace,
    requestTimeout,
    strictOpenAiCompliance = false,
    anthropicBeta,
    anthropicVersion,
    mistralFimCompletion,
    dangerouslyAllowBrowser,
    vertexStorageBucketName,
    providerFileName,
    providerModel,
    awsS3Bucket,
    awsS3ObjectKey,
    awsBedrockModel,
    fireworksAccountId,
    ...rest
  }: ApiClientInterface) {
    this.apiKey = apiKey ?? '';
    this.baseURL = baseURL ?? '';
    this.customHeaders = createHeaders({
      apiKey,
      config,
      virtualKey,
      traceID,
      metadata,
      provider,
      Authorization,
      cacheForceRefresh,
      debug,
      customHost,
      cacheNamespace,
      openaiProject,
      openaiOrganization,
      awsSecretAccessKey,
      awsAccessKeyId,
      awsSessionToken,
      awsRegion,
      vertexProjectId,
      vertexRegion,
      workersAiAccountId,
      azureResourceName,
      azureDeploymentId,
      azureApiVersion,
      azureEndpointName,
      huggingfaceBaseUrl,
      forwardHeaders,
      requestTimeout,
      strictOpenAiCompliance,
      anthropicVersion,
      mistralFimCompletion,
      anthropicBeta,
      dangerouslyAllowBrowser,
      vertexStorageBucketName,
      providerFileName,
      providerModel,
      awsS3Bucket,
      awsS3ObjectKey,
      awsBedrockModel,
      fireworksAccountId,
      ...rest,
    });
    this.portkeyHeaders = this.defaultHeaders();
    this.fetch = getFetch();
    this.responseHeaders = {};
  }

  protected defaultHeaders(): Record<string, string> {
    return {
      'Content-Type': 'application/json',
      [`${PORTKEY_HEADER_PREFIX}package-version`]: `portkey-${VERSION}`,
      ...getPlatformProperties(),
    };
  }

  _post<Rsp extends APIResponseType>(
    path: string,
    opts?: RequestOptions
  ): APIPromise<Rsp> {
    return this.methodRequest('post', path, opts);
  }

  _put<Rsp extends APIResponseType>(
    path: string,
    opts?: RequestOptions
  ): APIPromise<Rsp> {
    return this.methodRequest('put', path, opts);
  }

  _get<Rsp extends APIResponseType>(
    path: string,
    opts?: RequestOptions
  ): APIPromise<Rsp> {
    return this.methodRequest('get', path, opts);
  }

  _delete<Rsp extends APIResponseType>(
    path: string,
    opts?: RequestOptions
  ): APIPromise<Rsp> {
    return this.methodRequest('delete', path, opts);
  }

  protected generateError(
    status: number | undefined,
    errorResponse: object | undefined,
    message: string | undefined,
    headers: Headers | undefined
  ): APIError {
    return APIError.generate(status, errorResponse, message, headers);
  }

  _shouldRetry(response: Response): boolean {
    const retryStatusCode = response.status;
    const retryTraceId = response.headers.get('x-portkey-trace-id');
    const retryRequestId = response.headers.get('x-portkey-request-id');
    const retryGatewayException = response.headers.get(
      'x-portkey-gateway-exception'
    );

    if (
      retryStatusCode < 500 ||
      retryTraceId ||
      retryRequestId ||
      retryGatewayException
    ) {
      return false;
    }

    return true;
  }

  async request(
    opts: FinalRequestOptions,
    retryCount = 0
  ): Promise<APIResponseProps> {
    const context = new RequestContext(opts.signal);
    // Build the request.
    const { req, url } = this.buildRequest(opts, opts.signal ?? context.signal);

    if (context.abortedByUser) {
      context.dispose();
      throw new APIUserAbortError();
    }

    // Make the call to rubeus.
    let response: Response;
    try {
      response = await this.fetchWithContext(url, req, context);
    } catch (error) {
      context.dispose();
      if (context.abortedByUser) {
        throw new APIUserAbortError();
      }
      if (retryCount < this.maxRetries) {
        return this.request(opts, retryCount + 1);
      }
      const fetchError = castToError(error);
      if (fetchError.name === 'AbortError') {
        throw new APIConnectionTimeoutError({
          message: `${fetchError.message} \n STACK: ${fetchError.stack}`,
        });
      }
      throw new APIConnectionError({ cause: fetchError });
    }

    // Parse the response and check for errors.
    this.responseHeaders = createResponseHeaders(response.headers);
    if (!response.ok) {
      if (context.abortedByUser) {
        await cancelResponseBody(response);
        context.dispose();
        throw new APIUserAbortError();
      }
      if (retryCount < this.maxRetries && this._shouldRetry(response)) {
        await cancelResponseBody(response);
        context.dispose();
        return this.request(opts, retryCount + 1);
      }
      const errText = await response.text().catch(() => 'Unknown');
      const errJSON = safeJSON(errText);
      const errMessage = errJSON ? undefined : errText;
      context.dispose();
      throw this.generateError(
        response.status,
        errJSON,
        errMessage,
        this.responseHeaders
      );
    }
    // Receive and format the response.
    return {
      response,
      options: opts,
      responseHeaders: response.headers,
      context,
    };
  }

  private async fetchWithContext(
    url: string,
    req: RequestInit,
    context: RequestContext
  ): Promise<Response> {
    if (context.abortedByUser) {
      throw new APIUserAbortError();
    }

    let settled = false;
    const fetchResult = this.fetch(url, req).then(
      (response) => {
        if (settled && context.abortedByUser) {
          void cancelResponseBody(response);
          return { type: 'late' as const };
        }
        return { type: 'response' as const, response };
      },
      (error) => {
        if (settled && context.abortedByUser) {
          return { type: 'late' as const };
        }
        return { type: 'error' as const, error: castToError(error) };
      }
    );

    const abortResult = context
      .whenAborted()
      .then(() => ({ type: 'abort' as const }));
    const result = await Promise.race([fetchResult, abortResult]);
    settled = true;

    if (result.type === 'abort') {
      throw new APIUserAbortError();
    }
    if (result.type === 'error') {
      throw result.error;
    }
    if (result.type === 'response') {
      if (context.abortedByUser) {
        await cancelResponseBody(result.response);
        throw new APIUserAbortError();
      }
      return result.response;
    }
    throw new APIUserAbortError();
  }

  buildRequest(
    opts: FinalRequestOptions,
    signal: AbortSignal | null | undefined = opts.signal
  ): { req: RequestInit; url: string } {
    const url = new URL(this.baseURL + opts.path);
    const { method, body, extraHeaders } = opts;
    const reqHeaders: Record<string, string> = {
      ...this.defaultHeaders(),
      ...this.customHeaders,
      ...extraHeaders,
    };

    const agentConfig =
      typeof window === 'undefined' ? { agent: defaultHttpAgent } : {};

    const req: RequestInit = {
      method,
      headers: reqHeaders,
      ...agentConfig,
    };

    if (method !== 'get' && body !== undefined) {
      req.body = JSON.stringify(parseBody(body));
    }
    if (signal) {
      req.signal = signal;
    }
    return { req: req, url: url.toString() };
  }

  methodRequest<Rsp>(
    method: HTTPMethod,
    path: string,
    opts?: RequestOptions
  ): APIPromise<Rsp> {
    return new APIPromise(this.request({ method, path, ...opts }));
  }
}

export { RequestContext };
export type { RequestAbortReason } from './requestContext';
