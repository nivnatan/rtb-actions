package com.rtb.admin.routes.users

import akka.http.scaladsl.model.{StatusCode, StatusCodes}
import com.rtb.admin.routes.users.models.UserActionError

/**
 * Created by Niv on 10/11/2026
 */
package object constants {

  object UserActions {
    sealed abstract class UserAction(val name: String)
    case object Bundles extends UserAction("bundles")
    case object Entities extends UserAction("entities")

    def getAction(name: String): Option[UserAction] = {
      name.toLowerCase match {
        case Bundles.name       => Some(Bundles)
        case Entities.name      => Some(Entities)
        case _                  => None
      }
    }
  }

  object UserActionRouteErrors {
    sealed abstract class UserActionRouteError(_id: String, errorMsg: String, errorCode: Int) extends UserActionError(s"ROUTE_${_id}", errorMsg, StatusCodes.BadRequest, errorCode)
    case object InvalidCredentialsError extends UserActionRouteError("INVALID_CREDENTIALS", "invalid credentials", 1)
    case object InvalidActionError extends UserActionRouteError("INVALID_ACTION", "invalid action type", 2)
  }

  object UserActionRejections {
    sealed abstract class UserActionRejection(_id: String, errorMsg: String, statusCode: StatusCode, errorCode: Int) extends UserActionError(s"${_id}_REJECTION", errorMsg, statusCode, errorCode)
    case object RequestCapMinuteRejectionType extends UserActionRejection("REQUEST_CAP_MINUTE", "request cap minute", StatusCodes.TooManyRequests, 3)
    case object RequestCapHourlyRejectionType extends UserActionRejection("REQUEST_CAP_HOURLY", "request cap hourly", StatusCodes.TooManyRequests, 4)
    case object RequestCapDailyRejectionType extends UserActionRejection("REQUEST_CAP_DAILY", "request cap daily", StatusCodes.TooManyRequests, 5)
    case object EntityNotOwnedRejectionType extends UserActionRejection("ENTITY_NOT_OWNED", "entity not owned by user partner", StatusCodes.Forbidden, 13)
  }

  object UserActionErrors {
    case class UnknownError(error: String) extends UserActionError("UNKNOWN", error, StatusCodes.InternalServerError, 6)
  }

  object UserActionBundlesErrors {
    case object InvalidOperationError extends UserActionError("INVALID_OPERATION", "operation is invalid", StatusCodes.BadRequest, 7)
    case object InitBundleRequestError extends UserActionError("INIT_BUNDLES_REQUEST", "init bundles request error", StatusCodes.BadRequest, 8)
    case class BundleOperationFailedError(e: Throwable) extends UserActionError("OPERATION_FAILED", e.getMessage, StatusCodes.InternalServerError, 9)
  }

  object UserActionBundlesRejections {
    sealed abstract class UserActionBundlesRejection(_id: String, errorMsg: String, errorCode: Int) extends UserActionError(s"${_id}_BUNDLES_REJECTION", errorMsg, StatusCodes.BadRequest, errorCode)
    case object BundleListIsEmptyRequestRejectionType extends UserActionBundlesRejection("BUNDLES_LIST_EMPTY", "bundles list is empty", 10)
    case object BundleListIsMaxSizeRequestRejectionType extends UserActionBundlesRejection("BUNDLES_LIST_MAX_SIZE", "bundles list max size", 11)
  }

  object UserActionEntitiesErrors {
    case class EntitiesOperationFailedError(e: Throwable) extends UserActionError("ENTITIES_OPERATION_FAILED", e.getMessage, StatusCodes.InternalServerError, 12)
  }
}
