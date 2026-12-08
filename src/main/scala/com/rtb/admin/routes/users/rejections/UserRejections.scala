package com.rtb.admin.routes.users.rejections

import akka.http.scaladsl.server.{Directive0, Directives}
import akka.http.scaladsl.server.Directives.reject
import com.common.rtb.dao.RtbDao
import com.rtb.admin.routes.users.capping.CappingUtil.UserCapTypes
import com.rtb.admin.routes.users.constants.UserActionRejections.{EntityNotOwnedRejectionType, RequestCapDailyRejectionType, RequestCapHourlyRejectionType, RequestCapMinuteRejectionType, UserActionRejection}
import com.rtb.admin.routes.users.models.UserActionRequest

/**
 * Created by Niv on 10/11/2026
 */
class UserRejections(dao: RtbDao) {

  trait UserRouteRequestRejection {
    def rejectionType: UserActionRejection
    def pass(userActionRequest: UserActionRequest): Boolean
  }

  private object RequestCapMinuteRejection extends UserRouteRequestRejection {
    def rejectionType: UserActionRejection = RequestCapMinuteRejectionType
    def pass(userRequest: UserActionRequest): Boolean =
      userRequest.caps.get(UserCapTypes.Minute).exists(_ <= userRequest.adminUserData.requestsCapMinute)
  }

  private object RequestCapHourlyRejection extends UserRouteRequestRejection {
    def rejectionType: UserActionRejection = RequestCapHourlyRejectionType
    def pass(userRequest: UserActionRequest): Boolean =
      userRequest.caps.get(UserCapTypes.Hourly).exists(_ <= userRequest.adminUserData.requestsCapHour)
  }

  private object RequestCapDailyRejection extends UserRouteRequestRejection {
    def rejectionType: UserActionRejection = RequestCapDailyRejectionType
    def pass(userRequest: UserActionRequest): Boolean =
      userRequest.caps.get(UserCapTypes.Daily).exists(_ <= userRequest.adminUserData.requestsCapDay)
  }

  private object EntityNotOwnedRejection extends UserRouteRequestRejection {
    def rejectionType: UserActionRejection = EntityNotOwnedRejectionType
    def pass(userRequest: UserActionRequest): Boolean = {
      val partnerId = userRequest.adminUserData.partnerId
      userRequest.dspData.forall(d => partnerId.contains(d.partnerId)) &&
        userRequest.sspData.forall(s => partnerId.contains(s.partnerId))
    }
  }

  def pass(userRequest: UserActionRequest): Directive0 =
    rejections.find(!_.pass(userRequest)) match {
      case Some(r) => reject(r.rejectionType)
      case _       => Directives.pass
    }

  private final val rejections: Vector[UserRouteRequestRejection] = Vector(
    RequestCapMinuteRejection,
    RequestCapHourlyRejection,
    RequestCapDailyRejection,
    EntityNotOwnedRejection
  )
}
