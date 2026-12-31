import type { ConnectOptions } from "./types.js";
import { Agent, request, type IncomingMessage } from "node:http";
import { setTimeout as delay } from "node:timers/promises";
import { performance } from "node:perf_hooks";
import {
  decode,
  encode,
  type Request,
  type Response,
  type Route,
} from "./protocol.js";
import { check, KuduError, natural, record } from "./types.js";

export const CLIENT_LIMIT = 32 * 1024 * 1024;
export const PEER_LIMIT = 256 * 1024 * 1024;
export function validToken(value: string) {
  check(
    typeof value === "string" && /^[!-~]{1,1024}$/.test(value),
    "Expected a printable access token",
  );
}
export function validateCluster(options: ConnectOptions) {
  check(
    record(options.nodes) && Object.keys(options.nodes).length > 0,
    "Configure at least one node",
  );
  const members = Object.keys(options.nodes).sort();
  validToken(options.clusterId);
  validToken(options.clientToken);
  const origins = new Set<string>();
  for (const name of members) {
    validToken(name);
    const url = URL.parse(options.nodes[name]);
    check(
      url &&
        url.protocol === "http:" &&
        url.pathname === "/" &&
        !url.username &&
        !url.password &&
        !url.search &&
        !url.hash &&
        url.port !== "0",
      "Expected an HTTP origin for each node",
    );
    origins.add(url.origin);
  }
  check(origins.size === members.length, "Each node needs a distinct address");
  check(
    natural(options.rpcTimeoutMs ?? 1500, 1) &&
      natural(options.timeoutMs ?? 10000, 1),
    "Invalid timeout",
  );
  return members;
}

export async function body(stream: IncomingMessage, max: number) {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of stream) {
    size += chunk.length;
    check(size <= max, "Message exceeds size limit");
    chunks.push(chunk);
  }
  try {
    return decode(Buffer.concat(chunks).toString());
  } catch {
    throw new KuduError("INVALID_ARGUMENT", "Invalid message");
  }
}

export class Channel {
  private pool = new Agent({
    keepAlive: true,
    maxSockets: 64,
    maxFreeSockets: 16,
  });
  private closed = false;
  constructor(
    private options: ConnectOptions,
    private token: string,
  ) {}
  async send(node: string, path: string, payload: string, timeout: number) {
    check(!this.closed, "Connection is closed", "CLOSED");
    const address = this.options.nodes[node];
    check(Object.hasOwn(this.options.nodes, node), "Missing node address");
    const msg = await new Promise<{ error?: KuduError; value: unknown }>(
      (resolve, reject) => {
        const req = request(
          new URL(path, address),
          {
            agent: this.pool,
            method: "POST",
            signal: AbortSignal.timeout(Math.max(1, Math.ceil(timeout))),
            headers: {
              "content-type": "application/json",
              "content-length": Buffer.byteLength(payload),
              authorization: "Bearer " + this.token,
              "x-kudu-cluster": this.options.clusterId,
              "x-kudu-node": node,
            },
          },
          (res) => {
            void body(res, PEER_LIMIT).then(resolve, reject);
          },
        );
        req.on("error", reject);
        req.end(payload);
      },
    );
    if (msg.error)
      throw new KuduError(msg.error.code, msg.error.message, msg.error.leader);
    return msg.value;
  }
  close() {
    this.closed = true;
    this.pool.destroy();
  }
}

export class Remote implements Route {
  private channel: Channel;
  readonly members: string[];
  private leaders = new Map<string, string>();
  private closed = false;
  constructor(private options: ConnectOptions) {
    this.options = structuredClone(options);
    this.members = validateCluster(options);
    this.channel = new Channel(this.options, this.options.clientToken);
  }
  async call(
    group: string,
    voters: readonly string[],
    request: Request,
  ): Promise<Response> {
    let payload = encode({ group, request });
    // Drop optional lookup hints if they would make a valid scan too large.
    if (
      request.kind === "scan" &&
      request.scan.pointKeys &&
      Buffer.byteLength(payload) > CLIENT_LIMIT
    ) {
      const scan = { ...request.scan, pointKeys: undefined };
      payload = encode({ group, request: { kind: "scan", scan } });
    }
    check(Buffer.byteLength(payload) <= CLIENT_LIMIT, "Request exceeds 32 MiB");
    const deadline = performance.now() + (this.options.timeoutMs ?? 10000);
    let last = "No leader";
    while (performance.now() < deadline) {
      const remaining = new Set(voters);
      while (remaining.size && performance.now() < deadline) {
        check(!this.closed, "Client is closed", "CLOSED");
        const hint = this.leaders.get(group);
        const node =
          hint && remaining.has(hint) ? hint : remaining.values().next().value!;
        remaining.delete(node);
        try {
          const value = await this.channel.send(
            node,
            "/client",
            payload,
            Math.min(
              this.options.rpcTimeoutMs ?? 1500,
              deadline - performance.now(),
            ),
          );
          this.leaders.set(group, node);
          return value as Response;
        } catch (error) {
          if (error instanceof KuduError) {
            if (!["NOT_LEADER", "UNAVAILABLE", "IO_ERROR"].includes(error.code))
              throw error;
            if (error.leader && remaining.has(error.leader))
              this.leaders.set(group, error.leader);
          }
          last = String(error);
        }
      }
      await delay(Math.min(25, Math.max(0, deadline - performance.now())));
    }
    throw new KuduError(
      "UNAVAILABLE",
      `Deadline exceeded for ${group}. ${last}`,
    );
  }
  close() {
    this.closed = true;
    this.channel.close();
  }
}
