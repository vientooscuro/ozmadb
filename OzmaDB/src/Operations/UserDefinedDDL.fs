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
module SQL = OzmaDB.SQL.DDL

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

// Input argument types only, the way `to_regprocedure` wants them: no names, modes or defaults.
let private signaturePattern =
    let ident = """([a-z_\u0080-\uffff][a-z0-9_$\u0080-\uffff]*|"([^"]|"")+")"""
    let interval = "(year|month|day|hour|minute|second)"

    let name =
        String.concat
            "|"
            [ @"double\s+precision"
              @"national\s+(character|char)(\s+varying)?"
              @"(character|char|nchar|bit)\s+varying"
              @"(time|timestamp)(\s*\(\s*\d+\s*\))?\s+with(out)?\s+time\s+zone"
              $@"interval\s+{interval}(\s+to\s+{interval})?"
              $@"{ident}(\s*\.\s*{ident})*" ]

    let typ = $@"({name})(\s*\(\s*\d+(\s*,\s*-?\d+)?\s*\))?(\s*\[\s*\d*\s*\])*"

    $@"(?i)^\s*\(\s*({typ}(\s*,\s*{typ})*)?\s*\)\s*$"

let private signatureParams = Map.singleton 0 (SQL.VString signaturePattern)

// The signature was free-form text for a long time, so a function is also present when the
// registered DDL has created it under another signature.
let private missingFunctionsQuery =
    """with registered as materialized (
           select f.id, f.priority, f.ddl, f.signature, f.name, s.name as schema,
               f.signature ~ @0 as checkable,
               case when f.signature ~ @0
                   then pg_catalog.to_regprocedure(pg_catalog.format('%I.%I%s', s.name, f.name, f.signature))
               end as proc
           from public.user_functions f
           join public.schemas s on s.id = f.schema_id
           where f.enabled),
       same_name as (
           select f.id, p.oid, p.prosrc
           from registered f
           join pg_catalog.pg_namespace n on n.nspname = f.schema
           join pg_catalog.pg_proc p on p.pronamespace = n.oid and p.proname = f.name)
       select f.schema, f.name, f.signature, f.ddl, exists (select 1 from same_name p where p.id = f.id)
       from registered f
       where f.checkable and f.proc is null and not exists (
           select 1 from same_name p
           where p.id = f.id
             and not exists (select 1 from registered other where other.proc = p.oid)
             and (p.prosrc in ('', 'aggregate_dummy')
                  or strpos(f.ddl, p.prosrc) > 0
                  or strpos(f.ddl, replace(p.prosrc, '''', '''''')) > 0))
       order by f.priority, f.schema, f.name, f.signature"""

[<Struct>]
type private MissingFunction =
    { Schema: string
      Name: string
      Signature: string
      Ddl: string
      HasSameName: bool }

    override this.ToString() =
        sprintf "%s.%s%s" this.Schema this.Name this.Signature

let private missingUserFunctions (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) =
    task {
        let! exists = registryTablesExist transaction cancellationToken

        if not exists then
            return [||]
        else
            let decode =
                function
                | [| SQL.VString schema; SQL.VString name; SQL.VString signature; SQL.VString ddl; SQL.VBool hasSameName |] ->
                    { Schema = schema
                      Name = name
                      Signature = signature
                      Ddl = ddl
                      HasSameName = hasSameName }
                | _ -> failwith "Invalid function registry row"

            return!
                transaction.Connection.Query.ExecuteQuery missingFunctionsQuery signatureParams cancellationToken
                <| fun _ rows -> task { return! rows.Select(decode).ToArrayAsync(cancellationToken) }
    }

// Any SQL error marks the whole transaction as aborted; rollback to the savepoint restores it.
let private withSavepoint
    (transaction: DatabaseTransaction)
    (name: string)
    (cancellationToken: CancellationToken)
    (f: unit -> Task<'a>)
    : Task<'a> =
    task {
        let execute sql =
            transaction.Connection.Query.ExecuteNonQuery sql Map.empty cancellationToken

        let! _ = execute $"savepoint {name}"

        try
            let! ret = f ()
            let! _ = execute $"release savepoint {name}"
            return ret
        with e ->
            let! _ = execute $"rollback to savepoint {name}"
            let! _ = execute $"release savepoint {name}"
            return reraise' e
    }

// Before PostgreSQL 16 `to_regprocedure` raises on type names it can't parse, like reserved words.
let private tryMissingUserFunctions (logger: ILogger) transaction cancellationToken =
    task {
        try
            return!
                withSavepoint transaction "__udfddl_check" cancellationToken (fun () ->
                    missingUserFunctions transaction cancellationToken)
        with :? QueryExecutionException as e ->
            logger.LogWarning(e, "Failed to check registered functions, fix signatures in public.user_functions")
            return [||]
    }

let hasMissingUserFunctions logger transaction cancellationToken =
    task {
        let! missing = tryMissingUserFunctions logger transaction cancellationToken
        return not (Array.isEmpty missing)
    }

// Includes disabled functions.
let invalidFunctionSignatures (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) =
    task {
        let! exists = registryTablesExist transaction cancellationToken

        if not exists then
            return Set.empty
        else
            let sql =
                """select s.name, f.name, f.signature
                   from public.user_functions f
                   join public.schemas s on s.id = f.schema_id
                   where f.signature !~ @0"""

            let decode =
                function
                | [| SQL.VString schema; SQL.VString name; SQL.VString signature |] -> struct (schema, name, signature)
                | _ -> failwith "Invalid function registry row"

            let! rows =
                transaction.Connection.Query.ExecuteQuery sql signatureParams cancellationToken
                <| fun _ rows -> task { return! rows.Select(decode).ToArrayAsync(cancellationToken) }

            return Set.ofArray rows
    }

// Such a function would stop the next startup.
let checkFunctionsCreated (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) : Task =
    task {
        let! missing = missingUserFunctions transaction cancellationToken

        for func in missing do
            if not func.HasSameName then
                failwithf "DDL of registered function %O doesn't create it" func
    }

// The caller holds the migration lock. Let any error abort the entire startup transaction.
let restoreMissingUserFunctions (logger: ILogger) (transaction: DatabaseTransaction) cancellationToken =
    task {
        let! invalid = invalidFunctionSignatures transaction cancellationToken

        for struct (schema, name, signature) in invalid do
            logger.LogWarning(
                "Can't check that registered function {schema}.{name} exists because of its signature {signature}",
                schema,
                name,
                signature
            )

        let! missing = tryMissingUserFunctions logger transaction cancellationToken

        for func in missing do
            try
                let! _ =
                    withSavepoint transaction "__udfddl_restore" cancellationToken (fun () ->
                        transaction.Connection.Query.ExecuteNonQuery func.Ddl Map.empty cancellationToken)

                ()
            with e ->
                if not (isDuplicateDdlError e) then
                    raisefWithInner Exception e "Failed to restore registered function %O" func

        if Array.isEmpty missing then
            return 0
        else
            let! remaining = tryMissingUserFunctions logger transaction cancellationToken

            for func in remaining do
                if func.HasSameName then
                    logger.LogWarning("Signature of registered function {function} doesn't match its DDL", string func)
                else
                    failwithf "Registered function %O is still missing after recovery" func

            return missing.Length - remaining.Length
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
        for statement in Seq.append ddl.Types ddl.Functions do
            try
                let! _ =
                    withSavepoint transaction "__udfddl" cancellationToken (fun () ->
                        transaction.Connection.Query.ExecuteNonQuery statement.DDL Map.empty cancellationToken)

                ()
            with e ->
                onError statement e
    }

// Registered functions are managed by their DDL, not by the generated layout.
let protectUserFunctions (protectedFunctions: Set<SQL.SchemaObject>) (plan: SQL.SchemaOperation[]) =
    plan
    |> Array.filter (function
        | SQL.SODropFunction(funcRef, _) when Set.contains funcRef protectedFunctions -> false
        | _ -> true)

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
