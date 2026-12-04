/**
 * Copyright (c) 2026 OpenBKN
 * SPDX-License-Identifier: LicenseRef-OpenBKN
 * Licensed under the OpenBKN License, a modified Apache 2.0 with Additional
 * Conditions. See LICENSE for the full text.
 */

import { createServer, type AddressInfo, type Socket } from "node:net";
import { createRequire } from "node:module";

const require = createRequire(import.meta.url);

/** 跳板机参数（只用于建立 TCP 转发，不做任何命令执行）。 */
export type SshTunnelConfig = {
  host: string;
  port?: number;
  user: string;
  password?: string;
  privateKey?: string;
  passphrase?: string;
};

export type SshTunnel = {
  localHost: string;
  localPort: number;
  close: () => Promise<void>;
};

type SshStream = Socket & { on: (event: string, listener: () => void) => SshStream };
type SshClientLike = {
  connect: (config: Record<string, unknown>) => void;
  once: (event: "ready" | "error", listener: (error?: Error) => void) => SshClientLike;
  on: (event: "error" | "close", listener: (error?: Error) => void) => SshClientLike;
  forwardOut: (
    srcIP: string,
    srcPort: number,
    dstIP: string,
    dstPort: number,
    callback: (error: Error | undefined, stream: SshStream) => void,
  ) => void;
  end: () => void;
};

const CONNECT_TIMEOUT_MS = 12_000;

/**
 * 在本地开一个临时端口，把连接转发到 destination。
 * 只做端口转发：不执行远端命令，也不保存任何跳板机状态。
 */
export async function openSshTunnel(
  config: SshTunnelConfig,
  destination: { host: string; port: number },
): Promise<SshTunnel> {
  const ssh2 = require("ssh2") as { Client: new () => SshClientLike };
  const client = new ssh2.Client();

  await new Promise<void>((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error("SSH 跳板机连接超时")), CONNECT_TIMEOUT_MS);
    client.once("ready", () => {
      clearTimeout(timer);
      resolve();
    });
    client.once("error", (error?: Error) => {
      clearTimeout(timer);
      reject(error ?? new Error("SSH 跳板机连接失败"));
    });
    client.on("error", () => undefined);
    client.connect({
      host: config.host,
      port: config.port ?? 22,
      username: config.user,
      password: config.password,
      privateKey: config.privateKey,
      passphrase: config.passphrase,
      readyTimeout: CONNECT_TIMEOUT_MS,
    });
  });

  const server = createServer((socket) => {
    client.forwardOut("127.0.0.1", 0, destination.host, destination.port, (error, stream) => {
      if (error) {
        socket.destroy();
        return;
      }
      socket.pipe(stream);
      stream.pipe(socket);
      socket.on("error", () => stream.destroy());
      stream.on("error", () => socket.destroy());
    });
  });

  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", () => resolve());
  });

  const port = (server.address() as AddressInfo).port;
  return {
    localHost: "127.0.0.1",
    localPort: port,
    close: async () => {
      await new Promise<void>((resolve) => server.close(() => resolve()));
      client.end();
    },
  };
}
