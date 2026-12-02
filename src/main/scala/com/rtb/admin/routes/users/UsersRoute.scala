package com.rtb.admin.routes.users

import akka.http.scaladsl.model.{ContentTypes, HttpEntity}
import akka.http.scaladsl.model.headers.BasicHttpCredentials
import akka.http.scaladsl.server.{Directive1, Route}
import com.rtb.admin.config.{Config, ConfigSupport}
import com.rtb.admin.routes.users.errors.UsersErrorHandler
import akka.http.scaladsl.server.Directives._
import com.common.routes.{extractParams, isDebug}
import com.common.rtb.models.data.RtbAdminUserData
import com.common.utils.time.MyLocalDateTime
import com.rtb.admin.constants.Operations
import com.rtb.admin.routes.users.capping.CappingUtil.UserCapTypes.UserCapType
import com.rtb.admin.routes.users.constants.UserActionRouteErrors.InvalidCredentialsError
import com.rtb.admin.routes.users.constants.{UserActionRouteErrors, UserActions}
import com.rtb.admin.routes.users.constants.UserActions.UserAction
import com.rtb.admin.routes.users.handlers.UserActionHandlers
import com.rtb.admin.routes.users.models.{UserActionError, UserActionRequest, UserActionResult, UserActionSuccess}
import com.rtb.admin.routes.users.rejections.UserRejections
import com.rtb.admin.utils.counters.Counters.RtbActionsUsersRouteRequestsCount

import scala.util.{Failure, Success, Try}

/**
 * Created by Niv on 10/11/2026
 */
case class UsersRoute(config: Config) extends ConfigSupport with UsersErrorHandler {

  private val handlers    = new UserActionHandlers(config)
  private val rejections  = new UserRejections(dao)

  lazy val route: Route = {
    withErrorSupport {
      path("users" / "actions" / Segment) { action =>
        extractRequest(action) { userRequest =>
          countersHandler ! RtbActionsUsersRouteRequestsCount
          debug(s"$userRequest")
          rejections.pass(userRequest) {
            respond(userRequest, Try {
              handlers.getHandler(userRequest.action).handle(userRequest)
            })
          }
        }
      }
    }
  }

  private def extractRequest(action: String): Directive1[UserActionRequest] = {
    for {
      params          <- extractParams
      time            <- provide(MyLocalDateTime.now)
      credentials     <- extractCredentials.flatMap { case Some(c: BasicHttpCredentials) => provide(c) case _ => reject(InvalidCredentialsError) }: Directive1[BasicHttpCredentials]
      adminUserData   <- dao.getRtbAdminUserDataByUser(credentials.username).filter(u => credentials.password.nonEmpty && u.password == credentials.password).map(provide).getOrElse(reject(InvalidCredentialsError): Directive1[RtbAdminUserData])
      action          <- UserActions.getAction(action).map(provide).getOrElse(reject(UserActionRouteErrors.InvalidActionError)): Directive1[UserAction]
      operation       <- extractMethod.map(Operations.get)
      dspData         <- provide(params.get("dsp_id").flatMap(dao.getDspDataPerPublicId))
      sspData         <- provide(params.get("ssp_id").flatMap(dao.getSspDataPerPublicId))
      debug           <- isDebug
      payload         <- entity(as[String])
      caps            <- onComplete(cappingUtil.incrementAndGet(adminUserData)).map(_.getOrElse(Map.empty[UserCapType, Long]))
    } yield UserActionRequest(params, time, payload, adminUserData, action, operation, dspData, sspData, debug, caps)
  }

  private def respond(request: UserActionRequest, response: Try[UserActionResult]): Route = {
    debug(s"$response")

    response match {
      case Success(UserActionSuccess(payloadJson)) =>
        val body = s"""{"status":1,"data":$payloadJson}"""
        info(body)
        complete(
          HttpEntity(
            ContentTypes.`application/json`,
            body
          )
        )

      case Success(e: UserActionError)  =>
        onError(e)

      case Failure(e)  =>
        onError(e)
    }
  }
}
