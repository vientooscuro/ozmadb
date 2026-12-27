module OzmaDB.SQL.Chunk

open System.Collections.Generic

open OzmaDB.SQL.AST
open OzmaDB.SQL.Typecheck

type QueryChunk =
    { Offset: ValueExpr option
      Limit: ValueExpr option
      Where: ValueExpr option }

let emptyQueryChunk =
    { Offset = None
      Limit = None
      Where = None }
    : QueryChunk

let private applyToOrderLimit (chunk: QueryChunk) (orderLimit: OrderLimitClause) =
    let offsetExpr =
        match chunk.Offset with
        | None -> orderLimit.Offset
        | Some offset ->
            Some
            <| match orderLimit.Offset with
               | None -> offset
               | Some oldOffset ->
                   let safeOffset = VESpecialFunc(SFGreatest, [| VEValue(VInt 0); offset |])
                   VEBinaryOp(oldOffset, BOPlus, safeOffset)

    let limitExpr =
        match chunk.Limit with
        | None -> orderLimit.Limit
        | Some limit ->
            Some
            <| match orderLimit.Limit with
               | None -> limit
               | Some oldLimit ->
                   // If offset is used, we need to consider of it in limit too to prevent leaks.
                   let oldLimit =
                       match chunk.Offset with
                       | None -> oldLimit
                       | Some offset ->
                           let safeOffset = VESpecialFunc(SFGreatest, [| VEValue(VInt 0); offset |])
                           let newLimit = VEBinaryOp(oldLimit, BOMinus, safeOffset)
                           VESpecialFunc(SFGreatest, [| VEValue(VInt 0); newLimit |])

                   VESpecialFunc(SFLeast, [| oldLimit; limit |])

    { orderLimit with
        Offset = offsetExpr
        Limit = limitExpr }

// Windows and aggregates see all rows of the select, and set-returning functions can't be used in WHERE.
let private isRowExpr (expr: ValueExpr) =
    let mutable isRow = true

    iterValueExpr
        { idValueExprIter with
            Visit =
                function
                | VEWindowFunc _
                | VEAggFunc _ -> isRow <- false
                | VEFunc(name, _) when name = SQLName "generate_series" || not (Map.containsKey name sqlKnownFunctions) ->
                    isRow <- false
                | _ -> () }
        expr

    isRow

// Moves the condition inside of a select when that can't change the result. PostgreSQL does the same for a condition
// outside of a subquery, but realtime refreshes only recognize plain selects.
let private tryPushWhere (where: ValueExpr) (select: SelectExpr) : SelectExpr option =
    match select.Tree with
    | SSelect sel when
        not sel.Distinct
        && Array.isEmpty sel.GroupBy
        && Option.isNone sel.OrderLimit.Limit
        && Option.isNone sel.OrderLimit.Offset
        && Array.forall (fun (col: OrderColumn) -> isRowExpr col.Expr) sel.OrderLimit.OrderBy
        ->
        let columns = Dictionary<ColumnName, ValueExpr>()

        let isPlain =
            sel.Columns
            |> Array.forall (function
                | SCExpr(Some name, expr) -> isRowExpr expr && columns.TryAdd(name, expr)
                | SCExpr(None, expr) -> isRowExpr expr
                | SCAll _ -> false)

        let mutable isKnown = isPlain

        let expandColumn (ref: ColumnRef) =
            match columns.TryGetValue ref.Name with
            | (true, expr) when Option.isNone ref.Table -> expr
            | _ ->
                isKnown <- false
                VEColumn ref

        let innerWhere =
            genericMapValueExpr
                { idValueExprGenericMapper with
                    ColumnReference = expandColumn
                    Query =
                        fun query ->
                            // Its columns can refer to the outer select too.
                            isKnown <- false
                            query }
                where

        if isKnown then
            let newWhere =
                match sel.Where with
                | None -> innerWhere
                | Some oldWhere -> VEAnd(oldWhere, innerWhere)

            Some
                { select with
                    Tree = SSelect { sel with Where = Some newWhere } }
        else
            None
    | _ -> None

type private ChunkApplier(chunk: QueryChunk) =
    let applyLimitSelectTreeExpr: SelectTreeExpr -> SelectTreeExpr =
        function
        | SSelect sel ->
            SSelect
                { sel with
                    OrderLimit = applyToOrderLimit chunk sel.OrderLimit }
        | SValues _ as values ->
            // Outer select is the way.
            let fromAlias =
                { Name = SQLName "inner"
                  Columns = None }

            let innerSelect = selectExpr values
            let tableExpr = subSelectExpr fromAlias innerSelect

            let outerSelect =
                { emptySingleSelectExpr with
                    Columns = [| SCAll None |]
                    From = Some <| FTableExpr tableExpr
                    OrderLimit = applyToOrderLimit chunk emptyOrderLimitClause }

            SSelect outerSelect
        | SSetOp setOp ->
            SSetOp
                { setOp with
                    OrderLimit = applyToOrderLimit chunk setOp.OrderLimit }

    let applySelectExpr (select: SelectExpr) : SelectExpr =
        match chunk.Where with
        | None ->
            { select with
                Tree = applyLimitSelectTreeExpr select.Tree }
        | Some where ->
            match tryPushWhere where select with
            | Some newSelect ->
                { newSelect with
                    Tree = applyLimitSelectTreeExpr newSelect.Tree }
            | None ->
                // We need to create an outer SELECT with restrictions and its own limits.
                let fromAlias =
                    { Name = SQLName "inner"
                      Columns = None }

                let tableExpr = subSelectExpr fromAlias select

                let outerSelect =
                    { emptySingleSelectExpr with
                        Columns = [| SCAll None |]
                        From = Some <| FTableExpr tableExpr
                        Where = Some where
                        OrderLimit = applyToOrderLimit chunk emptyOrderLimitClause }

                selectExpr (SSelect outerSelect)

    member this.ApplySelectExpr select = applySelectExpr select

let selectExprChunk (chunk: QueryChunk) (select: SelectExpr) : SelectExpr =
    let applier = ChunkApplier chunk
    applier.ApplySelectExpr select

// Sorting only matters for the set of rows when there is a limit.
let private dropOrderWithoutLimit (orderLimit: OrderLimitClause) =
    if Option.isNone orderLimit.Limit && Option.isNone orderLimit.Offset then
        emptyOrderLimitClause
    else
        orderLimit

// The same rows, but in any order.
let unorderedSelectExpr (select: SelectExpr) : SelectExpr =
    let tree =
        match select.Tree with
        | SSelect sel ->
            SSelect
                { sel with
                    OrderLimit = dropOrderWithoutLimit sel.OrderLimit }
        | SSetOp setOp ->
            SSetOp
                { setOp with
                    OrderLimit = dropOrderWithoutLimit setOp.OrderLimit }
        | SValues _ as values -> values

    { select with Tree = tree }
