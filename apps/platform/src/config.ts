export type Config = {
  databaseUrl: string;
  port: number;
  host: string;
  token: string | null;
  allowPrivateWebhooks: boolean;
  webRoot: string | null;
  publicUrl: string;
};

export function loadConfig(env = process.env): Config {
  const databaseUrl = env.DATABASE_URL;
  if (!databaseUrl) throw new Error("DATABASE_URL is required");
  const port = Number(env.PORT ?? 8080);
  const host = env.HOST ?? "127.0.0.1";
  return {
    databaseUrl,
    port,
    host,
    token: env.BACKBEAT_TOKEN ? env.BACKBEAT_TOKEN : null,
    allowPrivateWebhooks: env.KNOCK_ALLOW_PRIVATE !== "0",
    webRoot: env.WEB_ROOT ?? null,
    publicUrl: env.PUBLIC_URL ?? `http://${host}:${port}`,
  };
}
