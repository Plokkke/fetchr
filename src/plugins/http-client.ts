export class HttpError extends Error {
  constructor(
    public readonly status: number,
    public readonly body: string,
  ) {
    super(`Request failed with status code ${status}`);
    this.name = 'HttpError';
  }
}

/** `fetch` that rejects on a non-2xx status and names the network failure instead of a bare "fetch failed". */
export async function httpFetch(url: string, init: RequestInit = {}): Promise<Response> {
  const response = await fetch(url, init).catch((error: unknown) => {
    const cause = <{ message?: string; code?: string } | undefined>(<Error>error).cause;
    const reason = cause?.message || cause?.code;
    throw reason ? new Error(reason, { cause: error }) : error;
  });
  if (!response.ok) {
    throw new HttpError(response.status, await response.text().catch(() => ''));
  }
  return response;
}
