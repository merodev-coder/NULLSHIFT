import { redis, log } from "./db.js";
export async function notifications(queue: string) {
  const sub = redis.duplicate();
  const sleepers = new Set<() => void>();
  sub.on("error", () => log("notification_error"));
  await sub.connect();
  await sub.subscribe("ns:q:" + queue + ":wake", () =>
    sleepers.values().next().value?.(),
  );
  return {
    idle: () =>
      new Promise<void>((resolve) => {
        function wake() {
          clearTimeout(timer);
          sleepers.delete(wake);
          resolve();
        }
        const timer = setTimeout(wake, 750);
        sleepers.add(wake);
      }),
    close() {
      for (const w of sleepers) w();
      sub.destroy();
    },
  };
}
