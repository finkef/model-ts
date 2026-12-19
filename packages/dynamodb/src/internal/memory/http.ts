import { once } from "node:events"
import { createServer } from "node:http"
import { Effect } from "effect"
import type { MemoryEngine } from "./engine.ts"
import { memoryResponse } from "./handler.ts"

// Allow a full BatchWriteItem request with base64-encoded binary attributes.
const maxBytes = 24 * 1024 * 1024

/** Allow SDK clients in other processes to share the scoped test engine. */
export const serveMemory = (engine: MemoryEngine) =>
  Effect.acquireRelease(
    Effect.promise(async () => {
      const server = createServer(async (req, res) => {
        const target = req.headers["x-amz-target"]
        if (
          req.method !== "POST" ||
          typeof target !== "string" ||
          !target.startsWith("DynamoDB_20120810.")
        ) {
          res.writeHead(400).end()
          return
        }

        try {
          const chunks: Buffer[] = []
          let length = 0
          for await (const chunk of req) {
            length += chunk.length
            if (length > maxBytes) {
              res.writeHead(413).end()
              return
            }
            chunks.push(chunk)
          }
          const result = await memoryResponse(
            engine,
            target,
            Buffer.concat(chunks),
          )
          res.writeHead(result.statusCode, result.headers).end(result.body)
        } catch {
          res.writeHead(500).end()
        }
      })
      server.listen(0, "127.0.0.1")
      await once(server, "listening")
      return server
    }),
    (server) =>
      Effect.promise(
        () =>
          new Promise<void>((resolve) => {
            server.close(() => resolve())
            server.closeAllConnections()
          }),
      ),
  ).pipe(
    Effect.map((server) => {
      const address = server.address()
      if (!address || typeof address === "string")
        throw new Error("Missing in-memory DynamoDB listener address")
      return `http://127.0.0.1:${address.port}`
    }),
  )
