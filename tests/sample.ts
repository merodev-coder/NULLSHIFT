// Loaded only in profiled benchmark subprocesses.
setInterval(() => {
  const { user, system } = process.cpuUsage();
  if (process.connected)
    process.send?.({
      cpuMs: (user + system) / 1000,
      rss: process.memoryUsage().rss,
    });
}, 250).unref();
