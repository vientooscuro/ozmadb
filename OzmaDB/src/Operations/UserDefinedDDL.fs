module OzmaDB.Operations.UserDefinedDDL

open System
open System.Linq
open System.Threading
open System.Threading.Tasks
open Microsoft.EntityFrameworkCore
open Microsoft.Extensions.Logging
open Npgsql

open OzmaDB.OzmaUtils
open OzmaDB.Connection
open OzmaDB.SQL.Query

module SQL = OzmaDB.SQL.AST

let private registryMissing (e: exn) =
    match e with
    | :? QueryExecutionException as qe ->
        match qe.InnerException with
        | :? PostgresException as pe -> pe.SqlState = "42P01" || pe.SqlState = "42703"
        | _ -> false
    | _ -> false

let private isDuplicateDdlError (e: exn) =
    match e with
    | :? QueryExecutionException as qe ->
        match qe.InnerException with
        | :? PostgresException as pe ->
            // User-defined DDL is executed on every migration, so statements like "create type" fail
            // on later runs. That's benign unless the statement was changed, so only warn about it.
            pe.SqlState = "42710" // duplicate_object
            || pe.SqlState = "42P07" // duplicate_table (defensive)
            || pe.SqlState = "42723" // duplicate_function
        | _ -> false
    | _ -> false

// Timeouts, cancellations and conflicts. The statement itself may be fine, so it makes no sense to run it again later.
let private isInterruption (e: exn) =
    match e with
    | :? QueryExecutionException as qe ->
        match qe.InnerException with
        | :? PostgresException as pe ->
            pe.SqlState = "55P03" // lock_not_available
            || pe.SqlState.StartsWith "40" // transaction_rollback
            || pe.SqlState.StartsWith "57" // operator_intervention
        | _ -> true
    | _ -> true

// DDL has to be idempotent, like `create or replace function`: it is executed on every migration.
type UserDefinedStatement =
    { Kind: string
      Schema: string
      Name: string
      Signature: string
      DDL: string }

type UserDefinedDDL =
    { Types: UserDefinedStatement[]
      Functions: UserDefinedStatement[] }

let private registryTablesExist (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) : Task<bool> =
    task {
        let! res =
            transaction.Connection.Query.ExecuteValueQuery
                "select to_regclass('public.user_types') is not null and to_regclass('public.user_functions') is not null"
                Map.empty
                cancellationToken

        match res with
        | Some(_, _, SQL.VBool exists) -> return exists
        | _ -> return false
    }

let loadUserDefinedDDL
    (transaction: DatabaseTransaction)
    (cancellationToken: CancellationToken)
    : Task<UserDefinedDDL> =
    task {
        let empty = { Types = [||]; Functions = [||] }

        try
            let! exists = registryTablesExist transaction cancellationToken

            if not exists then
                return empty
            else
                let! types =
                    transaction.System.UserTypes
                        .Where(fun t -> t.Enabled)
                        .OrderBy(fun t -> t.Priority)
                        .ThenBy(fun t -> t.Schema.Name)
                        .ThenBy(fun t -> t.Name)
                        .Select(fun t -> struct (t.Schema.Name, t.Name, t.Ddl))
                        .ToArrayAsync(cancellationToken)

                let! functions =
                    transaction.System.UserFunctions
                        .Where(fun f -> f.Enabled)
                        .OrderBy(fun f -> f.Priority)
                        .ThenBy(fun f -> f.Schema.Name)
                        .ThenBy(fun f -> f.Name)
                        .ThenBy(fun f -> f.Signature)
                        .Select(fun f -> struct (f.Schema.Name, f.Name, f.Signature, f.Ddl))
                        .ToArrayAsync(cancellationToken)

                let makeType struct (schemaName, name, ddl) =
                    { Kind = "type"
                      Schema = schemaName
                      Name = name
                      Signature = ""
                      DDL = ddl }

                let makeFunction struct (schemaName, name, signature, ddl) =
                    { Kind = "function"
                      Schema = schemaName
                      Name = name
                      Signature = signature
                      DDL = ddl }

                return
                    { Types = Array.map makeType types
                      Functions = Array.map makeFunction functions }
        with e when registryMissing e ->
            return empty
    }

let getProtectedUserFunctions (ddl: UserDefinedDDL) : Set<SQL.SchemaObject> =
    ddl.Functions
    |> Seq.map (fun func ->
        { Schema = Some <| SQL.SQLName func.Schema
          Name = SQL.SQLName func.Name }
        : SQL.SchemaObject)
    |> Set.ofSeq

let private applyStatements
    (transaction: DatabaseTransaction)
    (ddl: UserDefinedDDL)
    (cancellationToken: CancellationToken)
    (onError: UserDefinedStatement -> exn -> unit)
    : Task =
    task {
        let execute sql =
            transaction.Connection.Query.ExecuteNonQuery sql Map.empty cancellationToken

        for statement in Seq.append ddl.Types ddl.Functions do
            let! _ = execute "savepoint __udfddl"

            let! result =
                task {
                    try
                        let! _ = execute statement.DDL
                        return None
                    with e ->
                        return Some e
                }

            match result with
            | None -> ()
            | Some e ->
                // Any SQL error marks the whole tx aborted; rollback to savepoint restores it.
                let! _ = execute "rollback to savepoint __udfddl"
                onError statement e

            let! _ = execute "release savepoint __udfddl"
            ()
    }

let private raiseStatementError (statement: UserDefinedStatement) (e: exn) =
    raisefWithInner
        Exception
        e
        "Failed to apply user %s %s.%s%s"
        statement.Kind
        statement.Schema
        statement.Name
        statement.Signature

// Duplicates were already reported before the migration.
let applyUserDefinedDDL
    (transaction: DatabaseTransaction)
    (ddl: UserDefinedDDL)
    (cancellationToken: CancellationToken)
    : Task =
    applyStatements transaction ddl cancellationToken
    <| fun statement e ->
        if not (isDuplicateDdlError e) then
            raiseStatementError statement e

// Applies what is possible before the migration. The rest may depend on entities it creates.
let tryApplyUserDefinedDDL
    (logger: ILogger)
    (transaction: DatabaseTransaction)
    (ddl: UserDefinedDDL)
    (cancellationToken: CancellationToken)
    : Task =
    applyStatements transaction ddl cancellationToken
    <| fun statement e ->
        if isDuplicateDdlError e then
            logger.LogWarning(
                "User {kind} {schema}.{name}{signature} already exists and its DDL can't replace it, so changes in the DDL are not applied",
                statement.Kind,
                statement.Schema,
                statement.Name,
                statement.Signature
            )
        else if isInterruption e then
            raiseStatementError statement e
        else
            logger.LogInformation(
                e,
                "User {kind} {schema}.{name}{signature} can't be applied before the migration",
                statement.Kind,
                statement.Schema,
                statement.Name,
                statement.Signature
            )

// Statements `applyUserDefinedDDL` would execute, in the same order.
let userDefinedDDLStatements (ddl: UserDefinedDDL) : string list =
    Seq.append ddl.Types ddl.Functions
    |> Seq.map (fun statement -> statement.DDL)
    |> Seq.toList
