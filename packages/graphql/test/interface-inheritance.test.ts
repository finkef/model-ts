import { expect, it } from "@effect/vitest"
import { Effect, Schema } from "effect"
import { printSchema } from "graphql"
import { createBuilder, type Register } from "../src/GraphQL.ts"

const Model = Schema.Struct({ id: Schema.String })
type Types = Register<typeof Model, "Node", "interface"> &
  Register<typeof Model, "Versioned", "interface"> &
  Register<typeof Model, "Integration", "interface"> &
  Register<typeof Model, "EmailIntegration">

const G = createBuilder<Types, { readonly allowed: boolean }>()
const node = G.interface("Node", Model, {
  id: G.id(),
  label: G.field("String", () => "node"),
})
const versioned = G.interface("Versioned", Model, {
  version: G.field("String", {
    authorize: (_, __, context) => Effect.succeed(context.allowed),
    resolve: (root) => "v-" + root.id,
  }),
})
const integration = G.interface(
  "Integration",
  Model,
  {
    implements: ["Node", "Versioned"],
    resolveType: (root) => (root.id ? "EmailIntegration" : null),
  },
  {
    label: G.field("String", (root) => "integration-" + root.id),
  },
)
const email = G.object(
  "EmailIntegration",
  Model,
  { implements: ["Integration", "Node", "Versioned"] },
  {},
)
const query = G.queryField("integration", "Integration", () => ({ id: "1" }))
const definitions = { email, integration, versioned, node, query }

it.effect(
  "inherits authorization and prefers child overrides even when the parent is listed last",
  () =>
    Effect.gen(function* () {
      const built = G.schema(definitions)
      expect(printSchema(built.schema)).toContain(
        "interface Integration implements Node & Versioned",
      )
      const source = `{
        integration {
          __typename id label version
          ... on Node { nodeId: id }
          ... on Versioned { token: version }
        }
      }`
      expect(yield* G.execute(built, { source }, { allowed: true })).toEqual({
        data: {
          integration: {
            __typename: "EmailIntegration",
            id: "1",
            label: "integration-1",
            version: "v-1",
            nodeId: "1",
            token: "v-1",
          },
        },
      })
      const denied = yield* G.execute(
        built,
        { source: "{ integration { version } }" },
        { allowed: false },
      )
      expect(denied.errors?.[0]?.path).toEqual(["integration", "version"])
    }),
)

it("rejects a missing ancestor on the implementing object", () => {
  const email = G.object(
    "EmailIntegration",
    Model,
    { implements: ["Integration"] },
    {},
  )
  expect(() => G.schema({ ...definitions, email })).toThrow(
    /must implement Node/,
  )
})

it("reports circular interface inheritance before recursive field assembly", () => {
  const node = G.interface(
    "Node",
    Model,
    { implements: ["Integration"] },
    { id: G.id() },
  )
  expect(() => G.schema({ ...definitions, node })).toThrow(
    /Circular interface inheritance/,
  )
})
