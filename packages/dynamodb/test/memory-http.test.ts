import { DynamoDBClient } from "@aws-sdk/client-dynamodb"
import {
  DynamoDBDocumentClient,
  GetCommand,
  PutCommand,
} from "@aws-sdk/lib-dynamodb"
import { ManagedRuntime } from "effect"
import { expect, test } from "vitest"
import { Sandbox } from "../src/Sandbox.ts"

test("the memory sandbox has no HTTP endpoint by default", async () => {
  const runtime = ManagedRuntime.make(Sandbox.layerMemory())
  try {
    expect((await runtime.runPromise(Sandbox)).endpoint).toBeUndefined()
  } finally {
    await runtime.dispose()
  }
})

test("independent SDK clients share the in-memory table until the layer closes", async () => {
  const runtime = ManagedRuntime.make(Sandbox.layerMemory({ http: true }))
  const sandbox = await runtime.runPromise(Sandbox)
  const { endpoint, tableName: TableName } = sandbox
  expect(endpoint).toMatch(/^http:\/\/127\.0\.0\.1:\d+$/)
  const client = DynamoDBDocumentClient.from(
    new DynamoDBClient({
      endpoint,
      region: "local",
      maxAttempts: 1,
      credentials: { accessKeyId: "test", secretAccessKey: "test" },
    }),
  )
  const Key = { PK: "one", SK: "row" }
  const get = () => client.send(new GetCommand({ TableName, Key }))
  try {
    try {
      await runtime.runPromise(sandbox.seed({ ...Key, name: "seed" }))
      expect((await get()).Item).toEqual({ ...Key, name: "seed" })
      const Item = { ...Key, name: "updated" }
      await client.send(new PutCommand({ TableName, Item }))
      expect(await runtime.runPromise(sandbox.get(Key))).toEqual(Item)
      await expect(
        client.send(
          new PutCommand({
            TableName,
            Item,
            ConditionExpression: "attribute_not_exists(PK)",
          }),
        ),
      ).rejects.toMatchObject({ name: "ConditionalCheckFailedException" })
    } finally {
      await runtime.dispose()
    }
    await expect(get()).rejects.toThrow()
  } finally {
    client.destroy()
  }
})
