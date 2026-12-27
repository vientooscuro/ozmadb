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
            // User-defined DDL is executed both pre- and post-migration.
            // Non-idempotent statements like "create type" can fail during the post phase.
            // Treat "already exists"/duplicate-object errors as benign so registry writes stay stable.
            pe.SqlState = "42710" // duplicate_object
            || pe.SqlState = "42P07" // duplicate_table (defensive)
            || pe.SqlState = "42723" // duplicate_function
        | _ -> false
    | _ -> false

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

let private loadUserTypes (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) =
    task {
        try
            let! exists = registryTablesExist transaction cancellationToken

            if not exists then
                return [||]
            else
                let! rows =
                    transaction.System.UserTypes
                        .Where(fun t -> t.Enabled)
                        .OrderBy(fun t -> t.Priority)
                        .ThenBy(fun t -> t.Schema.Name)
                        .ThenBy(fun t -> t.Name)
                        .Select(fun t -> struct (t.Schema.Name, t.Name, t.Priority, t.Ddl))
                        .ToArrayAsync(cancellationToken)

                return rows
        with e when registryMissing e ->
            return [||]
    }

let private loadUserFunctions (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) =
    task {
        try
            let! exists = registryTablesExist transaction cancellationToken

            if not exists then
                return [||]
            else
                let! rows =
                    transaction.System.UserFunctions
                        .Where(fun f -> f.Enabled)
                        .OrderBy(fun f -> f.Priority)
                        .ThenBy(fun f -> f.Schema.Name)
                        .ThenBy(fun f -> f.Name)
                        .ThenBy(fun f -> f.Signature)
                        .Select(fun f -> struct (f.Schema.Name, f.Name, f.Signature, f.Priority, f.Ddl))
                        .ToArrayAsync(cancellationToken)

                return rows
        with e when registryMissing e ->
            return [||]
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

let getProtectedUserFunctions
    (transaction: DatabaseTransaction)
    (cancellationToken: CancellationToken)
    : Task<Set<SQL.SchemaObject>> =
    task {
        let! functions = loadUserFunctions transaction cancellationToken

        return
            functions
            |> Seq.map (fun entry ->
                let struct (schemaName, functionName, _, _, _) = entry

                let objRef: SQL.SchemaObject =
                    { Schema = Some <| SQL.SQLName schemaName
                      Name = SQL.SQLName functionName }

                objRef)
            |> Set.ofSeq
    }

// Registered functions are managed by their DDL, not by the generated layout.
let protectUserFunctions (protectedFunctions: Set<SQL.SchemaObject>) (plan: SQL.SchemaOperation[]) =
    plan
    |> Array.filter (function
        | SQL.SODropFunction(funcRef, _) when Set.contains funcRef protectedFunctions -> false
        | _ -> true)

let applyUserDefinedDDL (transaction: DatabaseTransaction) (cancellationToken: CancellationToken) : Task =
    task {
        let! userTypes = loadUserTypes transaction cancellationToken
        let! userFunctions = loadUserFunctions transaction cancellationToken

        let execWithSavepoint (savepointName: string) (ddl: string) =
            withSavepoint transaction savepointName cancellationToken (fun () ->
                transaction.Connection.Query.ExecuteNonQuery ddl Map.empty cancellationToken)

        for i, entry in Seq.indexed userTypes do
            let struct (schemaName, typeName, _, ddl) = entry
            let savepointName = sprintf "__udfddl_type_%d" i

            try
                let! _ = execWithSavepoint savepointName ddl
                ()
            with e ->
                if isDuplicateDdlError e then
                    ()
                else
                    raisefWithInner Exception e "Failed to apply user type %s.%s" schemaName typeName

        for i, entry in Seq.indexed userFunctions do
            let struct (schemaName, functionName, signature, _, ddl) = entry
            let savepointName = sprintf "__udfddl_func_%d" i

            try
                let! _ = execWithSavepoint savepointName ddl
                ()
            with e ->
                if isDuplicateDdlError e then
                    ()
                else
                    raisefWithInner
                        Exception
                        e
                        "Failed to apply user function %s.%s%s"
                        schemaName
                        functionName
                        signature
    }

// Statements `applyUserDefinedDDL` would execute, in the same order.
let userDefinedDDLStatements
    (transaction: DatabaseTransaction)
    (cancellationToken: CancellationToken)
    : Task<string list> =
    task {
        let! userTypes = loadUserTypes transaction cancellationToken
        let! userFunctions = loadUserFunctions transaction cancellationToken

        let typeStatements =
            userTypes
            |> Seq.map (fun entry ->
                let struct (_, _, _, ddl) = entry
                ddl)

        let functionStatements =
            userFunctions
            |> Seq.map (fun entry ->
                let struct (_, _, _, _, ddl) = entry
                ddl)

        return Seq.append typeStatements functionStatements |> Seq.toList
    }
