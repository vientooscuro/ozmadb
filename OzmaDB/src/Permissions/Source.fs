module OzmaDB.Permissions.Source

open System
open System.Runtime.Serialization
open Newtonsoft.Json
open Newtonsoft.Json.Linq

open OzmaDB.OzmaUtils
open OzmaDB.OzmaQL.AST
open OzmaDB.Triggers.Types

type ResolvedRoleRef = ResolvedEntityRef

type SourceAllowedField =
    { Insert: bool
      Select: string option
      Update: string option
      Check: string option }

type SourceAllowedEntity =
    { AllowBroken: bool
      AllowAllFields: bool
      Check: string option
      Insert: bool
      Select: string option
      Update: string option
      Delete: string option
      Fields: Map<FieldName, SourceAllowedField> }

type SourceAllowedSchema =
    { Entities: Map<EntityName, SourceAllowedEntity> }

type SourceAllowedDatabase =
    { Schemas: Map<SchemaName, SourceAllowedSchema> }

    member this.FindEntity(entity: ResolvedEntityRef) =
        match Map.tryFind entity.Schema this.Schemas with
        | None -> None
        | Some schema -> Map.tryFind entity.Name schema.Entities

// Identifies which actions/triggers a role may run with elevated (root) privileges.
// Checked at action/trigger invocation time; matching means the code executes as RTRoot.
type SourcePrivileges<'ref when 'ref: comparison> =
    { All: bool
      Schemas: Set<SchemaName>
      Refs: Set<'ref> }

    // Used when the field is missing, see `getTypeDefaultValue`.
    static member DefaultValue: SourcePrivileges<'ref> =
        { All = false
          Schemas = Set.empty
          Refs = Set.empty }

let unionSourcePrivileges (a: SourcePrivileges<'ref>) (b: SourcePrivileges<'ref>) : SourcePrivileges<'ref> =
    { All = a.All || b.All
      Schemas = Set.union a.Schemas b.Schemas
      Refs = Set.union a.Refs b.Refs }

// Older JSON dumps store privileges as a list of cases.
type SourcePrivilegesConverter<'ref when 'ref: comparison>() =
    inherit JsonConverter<SourcePrivileges<'ref>>()

    override this.CanWrite = false

    override this.ReadJson
        (reader: JsonReader, _objectType: Type, _existingValue, _hasExistingValue, serializer: JsonSerializer)
        : SourcePrivileges<'ref> =
        let addCase (privileges: SourcePrivileges<'ref>) (case: JToken) =
            match string case.[0] with
            | "SPAAll"
            | "SPTAll" -> { privileges with All = true }
            | "SPASchema"
            | "SPTSchema" ->
                { privileges with
                    Schemas = Set.add (case.[1].ToObject<SchemaName>(serializer)) privileges.Schemas }
            | "SPAAction"
            | "SPTTrigger" ->
                { privileges with
                    Refs = Set.add (case.[1].ToObject<'ref>(serializer)) privileges.Refs }
            | name -> raisef JsonSerializationException "Unknown privilege \"%s\"" name

        match JToken.Load reader with
        | :? JArray as cases -> cases |> Seq.fold addCase SourcePrivileges<'ref>.DefaultValue
        | token -> token.ToObject<SourcePrivileges<'ref>>(serializer)

    override this.WriteJson(_writer: JsonWriter, _value: SourcePrivileges<'ref>, _serializer: JsonSerializer) : unit =
        raise <| NotSupportedException()

type SourceRole =
    { Parents: Set<ResolvedRoleRef>
      Permissions: SourceAllowedDatabase
      AllowBroken: bool
      AllowAllEntities: bool
      AllowAllInsert: bool
      AllowAllUpdate: bool
      AllowAllDelete: bool
      DeniedUserViews: Set<ResolvedUserViewRef>
      [<DataMember(EmitDefaultValue = false); JsonConverter(typeof<SourcePrivilegesConverter<ResolvedEntityRef>>)>]
      PrivilegedActions: SourcePrivileges<ResolvedEntityRef>
      [<DataMember(EmitDefaultValue = false); JsonConverter(typeof<SourcePrivilegesConverter<TriggerRef>>)>]
      PrivilegedTriggers: SourcePrivileges<TriggerRef> }

type SourcePermissionsSchema = { Roles: Map<RoleName, SourceRole> }

let emptySourcePermissionsSchema: SourcePermissionsSchema = { Roles = Map.empty }

let mergeSourcePermissionsSchema (a: SourcePermissionsSchema) (b: SourcePermissionsSchema) : SourcePermissionsSchema =
    { Roles = Map.unionUnique a.Roles b.Roles }

type SourcePermissions =
    { Schemas: Map<SchemaName, SourcePermissionsSchema> }

let emptySourcePermissions: SourcePermissions = { Schemas = Map.empty }
