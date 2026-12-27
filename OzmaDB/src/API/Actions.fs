module OzmaDB.API.Actions

open System.Threading.Tasks
open Microsoft.Extensions.Logging
open Newtonsoft.Json.Linq

open OzmaDB.Actions.Run
open OzmaDB.Permissions.Types
open OzmaDB.API.Types
open OzmaDB.API.JavaScript
open OzmaDB.Exception

type ActionsAPI(api: IOzmaDBAPI) =
    let rctx = api.Request
    let ctx = rctx.Context
    let logger = ctx.LoggerFactory.CreateLogger<ActionsAPI>()

    member this.RunAction(req: RunActionRequest) : Task<Result<ActionResponse, ActionErrorInfo>> =
        wrapAPIResult rctx "runAction" req
        <| fun () ->
            task {
                match ctx.FindAction(req.Action) with
                | None ->
                    let msg = sprintf "Action %O not found" req.Action
                    return Error <| AERequest msg
                | Some(Ok action) ->
                    try
                        let shouldElevate =
                            match rctx.User.Effective.Type with
                            | RTRole { Role = Some role } ->
                                isPrivileged req.Action.Schema req.Action role.PrivilegedActions
                            | _ -> false

                        return!
                            rctx.RunWithSource(ESAction req.Action)
                            <| fun () ->
                                task {
                                    let args = Option.defaultWith (fun () -> JObject()) req.Args

                                    let runAction () =
                                        task {
                                            let run () = action.Run(args, ctx.CancellationToken)

                                            let! res, finishInfo =
                                                match action.Runtime with
                                                | :? OzmaJSEngine as e -> e.RunWithFinishInfo run
                                                | _ ->
                                                    task {
                                                        let! res = run ()
                                                        return (res, None)
                                                    }

                                            return
                                                Ok
                                                    { Result = res
                                                      FinishInfo = finishInfo }
                                        }

                                    if shouldElevate then
                                        return! rctx.RunAsRoot runAction
                                    else
                                        return! runAction ()
                                }
                    with :? ActionRunException as e when e.IsUserException ->
                        logger.LogError(e, "Exception in action {action}", req.Action)
                        return Error(AEException(fullUserMessage e, e.UserData))
                | Some(Error e) ->
                    logger.LogError(e, "Requested action {action} is broken", req.Action)
                    let msg = sprintf "Requested action %O is broken: %s" req.Action (fullUserMessage e)
                    return Error <| AEOther msg
            }

    interface IActionsAPI with
        member this.RunAction req = this.RunAction req
