import type { Schema } from "effect"
import type { GraphQLScalarType } from "graphql"
import { GraphQLEnumType } from "graphql"
import { type AnyDefinition } from "./Assembly.ts"
import type { RuntimeRef, ConnectionRef, Field } from "./FieldTypes.ts"
import {
  type FieldMap,
  type ResolverFields,
  type EnumFields,
  type SubscriptionFields,
  type CheckedFields,
  type SourceIssue,
  type SourceSlot,
} from "./FieldTypes.ts"
import { type Description, type Contextual } from "./FieldTypes.ts"
import {
  type Tag,
  type NamesOfKind,
  type RegistrationCheck,
  type CheckedMembers,
} from "./Registry.ts"
import { type DefinitionKind } from "./Registry.ts"
import type { AnyResolve, AnyConfig } from "./Resolver.ts"
import { input } from "./SchemaTypes.ts"
import { invalid, metadata } from "./SchemaTypes.ts"

export interface ObjectDefinition<
  N extends string,
  A,
  F,
  O extends ObjectOptions = {},
  C = {},
> extends Contextual<C> {
  readonly "~kind": "object"
  readonly "~name": N
  readonly "~model": Schema.Schema<A>
  readonly "~description"?: string
  readonly "~implements"?: O["implements"]
  readonly fields: F
}

export interface NamedDefinition<
  K extends DefinitionKind,
  N extends string,
  A,
> {
  readonly "~kind": K
  readonly "~name": N
  readonly "~model": Schema.Schema<A>
}

export interface ScalarDefinition<
  K extends "scalar" | "enum",
  N extends string,
  S extends Schema.Top,
> extends NamedDefinition<K, N, S["Type"]> {
  readonly "~scalar"?: GraphQLScalarType
  readonly schema: S["Rebuild"]
}

export interface InterfaceDefinition<
  N extends string,
  A,
  F,
  C = {},
  O extends ObjectOptions = {},
>
  extends NamedDefinition<"interface", N, A>, Contextual<C> {
  readonly "~description"?: string
  readonly "~implements"?: O["implements"]
  readonly "~resolveType"?: (value: A) => string | null
  readonly fields: F
}

export interface ObjectOptions extends Description {
  readonly implements?: readonly string[]
}

export interface AbstractOptions<
  A,
  Members extends readonly string[],
> extends Description {
  readonly members: Members
  readonly resolveType?: (value: A) => NoInfer<Members[number]> | null
}

export interface UnionDefinition<
  N extends string,
  A,
  Members extends readonly string[],
> extends NamedDefinition<"union", N, A> {
  readonly options: AbstractOptions<A, Members>
}

export interface RootDefinition<
  K extends "query" | "mutation" | "subscription",
  F,
  C = {},
> extends Contextual<C> {
  readonly "~kind": K
  readonly fields: F
}

/** Only the literal tag is read for implicit naming; output fields never inspect model ASTs. */
export function tagName(model: {
  readonly fields?: { readonly _tag?: Schema.Constraint }
}): string {
  const tag = model.fields?._tag?.ast
  return tag?._tag === "Literal" && typeof tag.literal === "string"
    ? tag.literal
    : invalid("Object model needs a literal _tag; use an explicit name")
}

export interface InterfaceOptions<
  Types,
  A,
  Parents extends readonly NamesOfKind<Types, "interface">[] =
    readonly NamesOfKind<Types, "interface">[],
> extends Description {
  readonly implements?: Parents
  readonly resolveType?: (value: A) => NamesOfKind<Types, "object"> | null
}

export type EnumValue<A> = A | ({ readonly value: A } & Description)
export interface EnumOptions<A> extends Description {
  readonly values: Readonly<Record<string, EnumValue<A>>>
}

type MappedValues<V> = V[keyof V] extends infer A
  ? A extends { readonly value: infer Value }
    ? Value
    : A
  : never

type CheckedEnumValues<A, V> = {
  readonly [K in keyof V]: [MappedValues<Pick<V, K>>] extends [A]
    ? unknown
    : "Use a literal from the registered enum model"
}

export type CompleteEnum<A, V> = [Exclude<A, MappedValues<V>>] extends [never]
  ? unknown
  : {
      readonly error: `Missing enum values: ${Exclude<A, MappedValues<V>> & string}; map every model literal in values`
    }

export interface EnumDefinition<
  N extends string,
  S extends Schema.Top,
> extends ScalarDefinition<"enum", N, S> {
  readonly "~enum"?: EnumOptions<S["Type"]>
}

/** Explicit member names are checked against the corresponding model, in order. */
type NamedMembers<
  Types,
  M extends readonly Schema.Top[],
  Names extends readonly string[],
> = Names["length"] extends M["length"]
  ? {
      readonly [I in keyof Names]: I extends keyof M
        ? Names[I] & RegistrationCheck<Types, Names[I], M[I]["Type"], "object">
        : never
    }
  : {
      readonly error: "Provide one registered object name per union model, in the same order"
    }

type Implemented<O> = O extends {
  readonly implements: readonly (infer I extends string)[]
}
  ? I
  : never

type Interfaces<M, Names> = Extract<
  M[keyof M],
  { readonly "~kind": "interface"; readonly "~name": Names }
>

/** A child interface can adapt a field for a different source shape.
 * Implementors list both interfaces but only inherit the child's version. */
type OverriddenFields<Parent, I> =
  Parent extends InterfaceDefinition<
    string,
    infer _A,
    infer F,
    infer _C,
    infer O
  >
    ? I extends Implemented<O>
      ? keyof F
      : never
    : never

/** Interface fields are known when the barrel is assembled, not at model registration. */
export type CheckedInterfaces<Types, M> = {
  readonly [K in keyof M]: M[K] extends
    | ObjectDefinition<infer N, infer A, infer F, infer O, infer _C>
    | InterfaceDefinition<infer N, infer A, infer F, infer _C, infer O>
    ? {
        readonly [I in Implemented<O>]: Interfaces<M, I> extends {
          readonly fields: infer IF
        }
          ? {
              readonly [
                P in Exclude<keyof IF, keyof F>
              ]: P extends OverriddenFields<Interfaces<M, Implemented<O>>, I>
                ? never
                : [SourceIssue<Types, A, P, IF[P]>] extends [never]
                  ? IF[P] extends SourceSlot<A>
                    ? never
                    : P
                  : P
            }[Exclude<keyof IF, keyof F>] extends infer Bad
            ? [Bad] extends [never]
              ? never
              : `${N}.${Bad & string}: cannot inherit ${I} field; supply a compatible source property or override with a resolver`
            : never
          : never
      }[Implemented<O>] extends infer Issue
      ? [Issue] extends [never]
        ? unknown
        : { readonly error: Issue }
      : never
    : unknown
}

export function mappedEnumeration(
  name: string,
  schema: Schema.Schema<string>,
  options: EnumOptions<string>,
): GraphQLEnumType {
  const ast = schema.ast
  const literals = (ast._tag === "Union" ? ast.types : [ast]).map((value) =>
    value._tag === "Literal" && typeof value.literal === "string"
      ? value.literal
      : invalid(`${name}: enums require string Schema.Literals`),
  )
  const values = Object.entries(options.values).map(([key, entry]) => {
    const config = typeof entry === "string" ? { value: entry } : entry
    if (!literals.includes(config.value))
      invalid(`${name}.${key}: value must be a model literal`)
    return [key, config] as const
  })
  if (
    literals.some(
      (literal) => !values.some(([, config]) => config.value === literal),
    )
  )
    invalid(`${name}: map every model literal in values`)
  // Aliases are ambiguous on serialization: require one external name per internal value.
  if (new Set(values.map(([, config]) => config.value)).size !== values.length)
    invalid(
      `${name}: enum values must be unique; use one name per model literal`,
    )
  return new GraphQLEnumType({
    name,
    ...metadata(ast),
    ...options,
    values: Object.fromEntries(values),
  })
}

export interface DefinitionBuilder<Types, G, C> {
  object<
    M extends Schema.Schema<{ readonly _tag: string }> & {
      readonly fields: { readonly _tag: Schema.Constraint }
    },
    const F extends FieldMap<M["Type"], C>,
  >(
    model: M & RegistrationCheck<Types, Tag<M>, NoInfer<M["Type"]>, "object">,
    fields: F & CheckedFields<Types, Tag<M>, M["Type"], NoInfer<F>>,
  ): ObjectDefinition<Tag<M>, M["Type"], F, {}, C>
  object<
    M extends Schema.Schema<{ readonly _tag: string }> & {
      readonly fields: { readonly _tag: Schema.Constraint }
    },
    const F extends FieldMap<M["Type"], C>,
    const O extends ObjectOptions & {
      readonly implements?: readonly NamesOfKind<Types, "interface">[]
    },
  >(
    model: M & RegistrationCheck<Types, Tag<M>, NoInfer<M["Type"]>, "object">,
    options: O,
    fields: F & CheckedFields<Types, Tag<M>, M["Type"], NoInfer<F>>,
  ): ObjectDefinition<Tag<M>, M["Type"], F, O, C>
  object<
    const N extends string,
    A,
    const F extends FieldMap<A, C>,
    const O extends ObjectOptions & {
      readonly implements?: readonly NamesOfKind<Types, "interface">[]
    } = {},
  >(
    name: N & RegistrationCheck<Types, N, NoInfer<A>, "object">,
    model: Schema.Schema<A>,
    options: O,
    fields: F & CheckedFields<Types, N, A, NoInfer<F>>,
  ): ObjectDefinition<N, A, F, O, C>
  interface<const N extends string, A, const F extends FieldMap<A, C>>(
    name: N & RegistrationCheck<Types, N, NoInfer<A>, "interface">,
    model: Schema.Schema<A>,
    fields: F & CheckedFields<Types, N, A, NoInfer<F>>,
  ): InterfaceDefinition<N, A, F, C>
  interface<
    const N extends string,
    A,
    const F extends FieldMap<A, C>,
    const Parents extends readonly NamesOfKind<Types, "interface">[] =
      readonly [],
  >(
    name: N & RegistrationCheck<Types, N, NoInfer<A>, "interface">,
    model: Schema.Schema<A>,
    options: InterfaceOptions<Types, NoInfer<A>, Parents>,
    fields: F & CheckedFields<Types, N, A, NoInfer<F>>,
  ): InterfaceDefinition<N, A, F, C, { readonly implements: Parents }>
  union<const N extends string, S extends Schema.Union<readonly Schema.Top[]>>(
    name: N & RegistrationCheck<Types, N, NoInfer<S["Type"]>, "union">,
    model: S & CheckedMembers<Types, NoInfer<S["members"]>>,
    options?: Description & {
      readonly resolveType?: (
        value: S["Type"],
      ) => NoInfer<Tag<S["members"][number]>> | null
    },
  ): UnionDefinition<N, S["Type"], readonly Tag<S["members"][number]>[]>
  union<
    const N extends string,
    S extends Schema.Union<readonly Schema.Top[]>,
    const Members extends readonly string[],
  >(
    name: N & RegistrationCheck<Types, N, NoInfer<S["Type"]>, "union">,
    model: S,
    options: AbstractOptions<NoInfer<S["Type"]>, Members> & {
      readonly members: Members &
        NamedMembers<Types, NoInfer<S["members"]>, Members>
    },
  ): UnionDefinition<N, S["Type"], Members>
  scalar<
    const N extends string,
    S extends Schema.Top & Schema.Codec<unknown, unknown>,
  >(
    name: N & RegistrationCheck<Types, N, NoInfer<S["Type"]>, "scalar">,
    codec: S,
    scalarType?: GraphQLScalarType,
  ): ScalarDefinition<"scalar", N, S>
  enum<const N extends string, S extends Schema.Literals<readonly string[]>>(
    name: N & RegistrationCheck<Types, N, NoInfer<S["Type"]>, "enum">,
    schema: S,
  ): EnumDefinition<N, S>
  enum<
    const N extends string,
    S extends Schema.Literals<readonly string[]>,
    const V extends Readonly<Record<string, EnumValue<string>>>,
  >(
    name: N & RegistrationCheck<Types, N, NoInfer<S["Type"]>, "enum">,
    schema: S,
    options: Description & {
      readonly values: V &
        CompleteEnum<NoInfer<S["Type"]>, V> &
        CheckedEnumValues<NoInfer<S["Type"]>, V>
    },
  ): EnumDefinition<N, S>
  readonly queryField: EnumFields<Types, C, "query"> &
    ResolverFields<Types, G, C, "query">
  readonly mutationField: EnumFields<Types, C, "mutation"> &
    ResolverFields<Types, G, C, "mutation">
  readonly subscriptionField: SubscriptionFields<Types, G, C, "subscription">
}

export function makeDefinitions<Types, G, C>(
  rootField: (
    ref: RuntimeRef | ConnectionRef<string>,
    input: AnyResolve | AnyConfig,
  ) => Field<unknown>,
): DefinitionBuilder<Types, G, C> {
  const object = (...args: readonly unknown[]) => {
    const explicit = typeof args[0] === "string"
    // Public overloads validate each positional argument before this boundary.
    const model = (explicit ? args[1] : args[0]) as Schema.Top & {
      readonly fields?: { readonly _tag?: Schema.Constraint }
    }
    const name = explicit ? args[0] : tagName(model)
    const rest = args.slice(explicit ? 2 : 1)
    const options = (rest.length === 1 ? {} : rest[0]) as ObjectOptions
    return {
      "~kind": "object",
      "~name": name,
      "~model": model,
      "~implements": options.implements ?? [],
      ...(options.description === undefined
        ? {}
        : { "~description": options.description }),
      fields: rest.at(-1),
    }
  }
  // The overloads enforce registration and field contracts before this erased
  // construction boundary; the runtime stores their validated metadata unchanged.
  return {
    object,
    interface: (
      name: string,
      model: Schema.Top,
      ...rest:
        | [AnyDefinition["fields"]]
        | [
            ObjectOptions & {
              readonly resolveType?: (value: unknown) => string | null
            },
            AnyDefinition["fields"],
          ]
    ) => {
      const [options, fieldMap] =
        rest.length === 1 ? [undefined, rest[0]] : rest
      return {
        "~kind": "interface",
        "~name": name,
        "~model": model,
        "~description": options?.description,
        "~implements": options?.implements ?? [],
        "~resolveType": options?.resolveType,
        fields: fieldMap,
      }
    },
    union: (
      name: string,
      model: Schema.Union<readonly Schema.Top[]>,
      options?: Description & {
        readonly members?: readonly string[]
        readonly resolveType?: (value: unknown) => string | null
      },
    ) => ({
      "~kind": "union",
      "~name": name,
      "~model": model,
      options: {
        ...options,
        members:
          options?.members ??
          model.members.map((member) =>
            // The implicit-members overload requires tagged models; explicit members bypass this branch.
            tagName(
              member as Schema.Top & {
                readonly fields?: { readonly _tag?: Schema.Constraint }
              },
            ),
          ),
      },
    }),
    scalar: (
      name: string,
      model: Schema.Top,
      scalarType?: GraphQLScalarType,
    ) => {
      if (scalarType && scalarType.name !== name)
        invalid(
          `Scalar name ${scalarType.name} does not match ${name}; register the scalar under its existing name`,
        )
      return {
        "~kind": "scalar",
        "~name": name,
        "~model": model,
        schema: input(name, model),
        "~scalar": scalarType,
      }
    },
    enum: (
      name: string,
      model: Schema.Literals<readonly string[]>,
      options?: EnumOptions<string>,
    ) => ({
      "~enum": options,
      "~kind": "enum",
      "~name": name,
      "~model": model,
      schema: input(name, model),
    }),
    queryField: (
      name: string,
      ref: RuntimeRef | ConnectionRef<string>,
      input: AnyResolve | AnyConfig,
    ) => ({
      "~kind": "query",
      fields: { [name]: rootField(ref, input) },
    }),
    mutationField: (
      name: string,
      ref: RuntimeRef | ConnectionRef<string>,
      input: AnyResolve | AnyConfig,
    ) => ({
      "~kind": "mutation",
      fields: { [name]: rootField(ref, input) },
    }),
    subscriptionField: (
      name: string,
      ref: RuntimeRef | ConnectionRef<string>,
      input: AnyResolve | AnyConfig,
    ) => ({
      "~kind": "subscription",
      fields: { [name]: rootField(ref, input) },
    }),
  } as unknown as DefinitionBuilder<Types, G, C>
}
