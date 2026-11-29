/** A controllable `text/event-stream` answer for tests. */
export function sseStream(status = 200) {
  const enc = new TextEncoder();
  let ctl!: ReadableStreamDefaultController<Uint8Array>;
  const body = new ReadableStream<Uint8Array>({
    start(c) {
      ctl = c;
    },
  });
  return {
    response: new Response(body, {
      status,
      headers: { "content-type": "text/event-stream" },
    }),
    push(text: string) {
      ctl.enqueue(enc.encode(text));
    },
    close() {
      ctl.close();
    },
  };
}

/** One `change` event frame. */
export function changeFrame(id: string, data: unknown = { op: "insert" }) {
  return `id: ${id}\nevent: change\ndata: ${JSON.stringify(data)}\n\n`;
}
