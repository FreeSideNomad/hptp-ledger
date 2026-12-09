import { GlobalRegistrator } from "@happy-dom/global-registrator";

// Keep Bun's own fetch / Response / ReadableStream; happy-dom supplies the DOM only.
const keep = { fetch, Response, Request, Headers, ReadableStream, AbortController, URL, EventSource: undefined as unknown };
GlobalRegistrator.register({ url: "http://127.0.0.1:5173" });
Object.assign(globalThis, { fetch: keep.fetch, Response: keep.Response, Request: keep.Request, Headers: keep.Headers, ReadableStream: keep.ReadableStream, AbortController: keep.AbortController });
