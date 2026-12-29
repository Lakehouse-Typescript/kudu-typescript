import { createServer, type IncomingMessage } from "node:http";
import { once } from "node:events";
import { timingSafeEqual } from "node:crypto";
import { encode } from "./protocol.js";
import { Replica } from "./replica.js";
import {
  body,
  Channel,
  CLIENT_LIMIT,
  PEER_LIMIT,
  validToken,
  validateCluster,
} from "./transport.js";
import {
  check,
  KuduError,
  type ConnectOptions,
  type RaftStatus,
} from "./types.js";
import type { Reply } from "./raft.js";
export type { RaftStatus } from "./types.js";

export interface ServerOptions extends ConnectOptions {
  id: string;
  directory: string;
  peerToken: string;
  electionMs?: number;
  heartbeatMs?: number;
  checkpointEntries?: number;
}
export interface KuduServer {
  status(): RaftStatus[];
  close(): Promise<void>;
  [Symbol.asyncDispose](): Promise<void>;
}
function authenticate(
  req: IncomingMessage,
  config: ServerOptions,
  peer: boolean,
) {
  const actual = Buffer.from(req.headers.authorization ?? "");
  const expected = Buffer.from(
    "Bearer " + (peer ? config.peerToken : config.clientToken),
  );
  check(
    actual.length === expected.length && timingSafeEqual(actual, expected),
    "Access denied",
    "UNAUTHORIZED",
  );
  check(
    req.headers["x-kudu-cluster"] === config.clusterId &&
      req.headers["x-kudu-node"] === config.id,
    "Cluster or node mismatch",
    "CONFLICT",
  );
}

/** Start a durable replica on the HTTP origin assigned to its ID. */
export async function startKuduServer(
  options: ServerOptions,
): Promise<KuduServer> {
  const config = structuredClone(options);
  const members = validateCluster(config);
  validToken(config.peerToken);
  check(
    config.clientToken !== config.peerToken,
    "Use separate peer and client tokens",
  );
  check(
    members.includes(config.id),
    "Local node ID is missing from the voter set",
  );
  check(
    typeof config.directory === "string" && config.directory.length > 0,
    "A server requires a data directory",
  );
  const url = new URL(config.nodes[config.id]);
  const channel = new Channel(config, config.peerToken);
  const replica = new Replica(
    config.id,
    members,
    config.clusterId,
    config.directory,
    {
      heartbeatMs: config.heartbeatMs ?? 80,
      electionMs: config.electionMs ?? 500,
      checkpointEntries: config.checkpointEntries ?? 2048,
    },
    async (node, group, rpc) => {
      const payload = encode({ group, rpc, members });
      return (await channel.send(
        node,
        "/raft",
        payload,
        config.rpcTimeoutMs ?? 1200,
      )) as Reply;
    },
  );
  const dispatch = async (req: IncomingMessage) => {
    const peer = req.url === "/raft";
    authenticate(req, config, peer);
    check(req.method === "POST", "Expected POST");
    if (req.url === "/status") return replica.status();
    check(peer || req.url === "/client", "Unknown RPC");
    const msg = await body(req, peer ? PEER_LIMIT : CLIENT_LIMIT);
    check(typeof msg?.group === "string", "Expected a group ID");
    if (peer) {
      check(
        Array.isArray(msg.members) &&
          msg.members.length === members.length &&
          members.every((id, i) => id === msg.members[i]),
        "Cluster membership mismatch",
        "CONFLICT",
      );
      return replica.receive(msg.group, msg.rpc);
    }
    return replica.execute(msg.group, msg.request);
  };
  const server = createServer(async (req, res) => {
    res.setHeader("content-type", "application/json");
    try {
      const value = await dispatch(req);
      res.end(encode({ value }));
    } catch (reason) {
      const error =
        reason instanceof KuduError
          ? reason
          : new KuduError("IO_ERROR", "Server could not process this request");
      res.statusCode = error.code === "UNAUTHORIZED" ? 403 : 400;
      res.end(
        encode({
          error: {
            code: error.code,
            message: error.message,
            leader: error.leader,
          },
        }),
      );
    }
  });
  try {
    server.listen(Number(url.port || 80), url.hostname.replace(/^\[|\]$/g, ""));
    await once(server, "listening");
  } catch (e) {
    replica.close();
    channel.close();
    throw e;
  }
  let closing: Promise<void> | undefined;
  const close = () =>
    (closing ??= new Promise<void>((resolve, reject) => {
      server.close((error) => (error ? reject(error) : resolve()));
      server.closeAllConnections();
      replica.close();
      channel.close();
    }));
  return {
    status: () => replica.status(),
    close,
    [Symbol.asyncDispose]: close,
  };
}

export async function nodeStatus(
  config: ConnectOptions,
  id: string,
): Promise<RaftStatus[]> {
  validateCluster(config);
  const channel = new Channel(config, config.clientToken);
  try {
    return (await channel.send(
      id,
      "/status",
      "{}",
      config.rpcTimeoutMs ?? 1500,
    )) as RaftStatus[];
  } finally {
    channel.close();
  }
}
