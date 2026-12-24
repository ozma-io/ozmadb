module OzmaDB.Permissions.Schema

open System
open System.Linq
open System.Linq.Expressions
open System.Threading
open System.Threading.Tasks
open Microsoft.EntityFrameworkCore

open OzmaDB.OzmaUtils
open OzmaDB.Permissions.Source
open OzmaDB.OzmaQL.AST
open OzmaDBSchema.System

type SchemaRolesException(message: string) =
    inherit Exception(message)

let private makeSourceAllowedField (field: RoleColumnField) : SourceAllowedField =
    { Insert = field.Insert
      Select = Option.ofObj field.Select
      Update = Option.ofObj field.Update
      Check = Option.ofObj field.Check }

let private makeSourceAllowedEntity (entity: RoleEntity) : SourceAllowedEntity =
    let fields =
        entity.ColumnFields
        |> Seq.map (fun col -> (OzmaQLName col.ColumnName, makeSourceAllowedField col))
        |> Map.ofSeqUnique

    { Fields = fields
      AllowBroken = entity.AllowBroken
      AllowAllFields = entity.AllowAllFields
      Check = Option.ofObj entity.Check
      Insert = entity.Insert
      Select = Option.ofObj entity.Select
      Update = Option.ofObj entity.Update
      Delete = Option.ofObj entity.Delete }

let private makeSourceAllowedEntities (entity: RoleEntity) : Map<EntityName, SourceAllowedEntity> =
    Map.singleton (OzmaQLName entity.Entity.Name) (makeSourceAllowedEntity entity)

let private makeSourceAllowedDatabase (role: Role) : SourceAllowedDatabase =
    let schemas =
        role.Entities
        |> Seq.map (fun entity -> (OzmaQLName entity.Entity.Schema.Name, makeSourceAllowedEntities entity))
        |> Map.ofSeqWith (fun name -> Map.unionUnique)
        |> Map.map (fun name entities -> { Entities = entities }: SourceAllowedSchema)

    { Schemas = schemas }

let private makeSourceRole (role: Role) : SourceRole =
    let privilegedActions =
        seq {
            if role.AllowAllActions then
                yield SPAAll

            for schemaName in role.AllowAllActionsForSchemas do
                yield SPASchema(OzmaQLName schemaName)

            for a in role.AllowedActions |> Seq.ofObj do
                yield
                    SPAAction
                        { Schema = OzmaQLName a.Action.Schema.Name
                          Name = OzmaQLName a.Action.Name }
        }
        |> Set.ofSeq

    let privilegedTriggers =
        seq {
            if role.AllowAllTriggers then
                yield SPTAll

            for schemaName in role.AllowAllTriggersForSchemas do
                yield SPTSchema(OzmaQLName schemaName)

            for t in role.AllowedTriggers |> Seq.ofObj do
                yield
                    SPTTrigger
                        { Schema = OzmaQLName t.Trigger.Schema.Name
                          Entity =
                            { Schema = OzmaQLName t.Trigger.TriggerEntity.Schema.Name
                              Name = OzmaQLName t.Trigger.TriggerEntity.Name }
                          Name = OzmaQLName t.Trigger.Name }
        }
        |> Set.ofSeq

    { Parents =
        role.Parents
        |> Seq.map (fun role ->
            { Schema = OzmaQLName role.Parent.Schema.Name
              Name = OzmaQLName role.Parent.Name })
        |> Set.ofSeqUnique
      Permissions = makeSourceAllowedDatabase role
      AllowBroken = role.AllowBroken
      AllowAllEntities = role.AllowAllEntities
      AllowAllInsert = role.AllowAllInsert
      AllowAllUpdate = role.AllowAllUpdate
      AllowAllDelete = role.AllowAllDelete
      DeniedUserViews =
        role.DeniedUserViews
        |> Seq.map (fun d ->
            { Schema = OzmaQLName d.UserView.Schema.Name
              Name = OzmaQLName d.UserView.Name })
        |> Set.ofSeq
      PrivilegedActions = privilegedActions
      PrivilegedTriggers = privilegedTriggers }

let private makeSourcePermissionsSchema (schema: Schema) : SourcePermissionsSchema =
    { Roles =
        schema.Roles
        |> Seq.map (fun role -> (OzmaQLName role.Name, makeSourceRole role))
        |> Map.ofSeqUnique }

let buildSchemaPermissions
    (db: SystemContext)
    (filter: Expression<Func<Schema, bool>> option)
    (cancellationToken: CancellationToken)
    : Task<SourcePermissions> =
    task {
        let currentSchemas = db.GetRolesObjects()

        let currentSchemas =
            match filter with
            | None -> currentSchemas
            | Some expr -> currentSchemas.Where(expr)

        let! schemas = currentSchemas.ToListAsync(cancellationToken)

        let sourceSchemas =
            schemas
            |> Seq.map (fun schema -> (OzmaQLName schema.Name, makeSourcePermissionsSchema schema))
            |> Map.ofSeqUnique

        return ({ Schemas = sourceSchemas }: SourcePermissions)
    }
