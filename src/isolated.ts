import {
  Worker,
  parentPort,
  workerData,
  isMainThread,
} from "node:worker_threads";
import type { Handler } from "./worker.js";
import { pathToFileURL } from "node:url";
import { resolve } from "node:path";
// Module and export are selected by trusted registration code only.
export function isolated(file: string, exportName: string): Handler {
  const url = pathToFileURL(resolve(file)).href;
  return async (data, { signal, id, attempt }) => {
    signal.throwIfAborted();
    const w = new Worker(new URL(import.meta.url), {
      workerData: { url, exportName, data, id, attempt },
      env: {},
      resourceLimits: { maxOldGenerationSizeMb: 64, stackSizeMb: 4 },
    });
    const stop = () => {
      void w.terminate();
    };
    signal.addEventListener("abort", stop, { once: true });
    try {
      return await new Promise((resolve, reject) => {
        w.once("message", resolve);
        w.once("error", reject);
        w.once("exit", () => reject(Error("isolated exit")));
      });
    } finally {
      signal.removeEventListener("abort", stop);
      await w.terminate();
    }
  };
}
if (!isMainThread && parentPort) {
  const { url, exportName, data, id, attempt } = workerData;
  const fn: Handler = (await import(url))[exportName];
  parentPort.postMessage(
    await fn(data, { id, attempt, signal: new AbortController().signal }),
  );
}
