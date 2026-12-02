package com.rtb.admin.routes.users.capping

import com.common.config.AerospikeConfiguration
import com.common.rtb.capping.RtbCappingClient.{Namespace, Set}
import com.common.rtb.models.data.RtbAdminUserData
import com.common.utils.capping.clients.AerospikeCappingClient
import com.common.utils.time.TimeUtil.{DaySeconds, HourSeconds, MinutesSeconds, formatDateNoDelimiters, formatDatetimeWithHour, formatDatetimeWithMinute}
import com.rtb.admin.routes.users.capping.CappingUtil.UserCapTypes.{Daily, Hourly, Minute, UserCapType}
import java.time.{LocalDateTime, ZoneOffset}
import scala.concurrent.{ExecutionContext, Future}

/**
 * Created by Niv on 02/12/2026
 */
object CappingUtil {
  object UserCapTypes {
    sealed abstract class UserCapType
    case object Minute extends UserCapType
    case object Hourly extends UserCapType
    case object Daily extends UserCapType
  }
}

class CappingUtil(implicit ec: ExecutionContext, classLoader: ClassLoader) {

  private lazy val client = AerospikeCappingClient(AerospikeConfiguration.Nodes, Namespace, Set)

  def incrementAndGet(userData: RtbAdminUserData): Future[Map[UserCapType, Long]] = {
    val now = LocalDateTime.now(ZoneOffset.UTC)

    Future.traverse(Seq(Minute, Hourly, Daily)) { capType =>
      val (window, ttl) = capType match {
        case Minute => (s"m:${formatDatetimeWithMinute.format(now)}", 2L * MinutesSeconds)
        case Hourly => (s"h:${formatDatetimeWithHour.format(now)}",   2L * HourSeconds)
        case Daily  => (s"d:${formatDateNoDelimiters.format(now)}",   2L * DaySeconds)
      }
      client.addCappingAndGet(s"usr:${userData.id}:$window", 1, ttl).map(capType -> _)
    }.map(_.toMap)
  }
}
