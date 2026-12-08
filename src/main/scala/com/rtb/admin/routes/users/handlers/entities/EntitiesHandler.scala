package com.rtb.admin.routes.users.handlers.entities

import com.common.utils.logging.LoggingSupport
import com.rtb.admin.config.{Config, ConfigSupport}
import com.rtb.admin.constants.Operations
import com.rtb.admin.routes.users.handlers.UserActionHandler
import com.rtb.admin.routes.users.models.{UserActionRequest, UserActionResult}
import com.common.utils.json.JsonUtil
import com.rtb.admin.routes.users.models.UserActionSuccess
import com.rtb.admin.routes.users.constants.UserActionBundlesErrors.InvalidOperationError
import com.rtb.admin.routes.users.constants.UserActionEntitiesErrors.EntitiesOperationFailedError
import com.common.utils.types.TypesUtil._

/**
 * Created by Niv on 08/12/2026
 */
class EntitiesHandler(val config: Config) extends UserActionHandler with ConfigSupport with LoggingSupport {

  override def handle(userRequest: UserActionRequest): UserActionResult =
    userRequest.operation match {
      case Some(Operations.Get) =>
        val partnerId = userRequest.adminUserData.partnerId
        val dsps = partnerId.toSeq.flatMap(dao.getDspsDataPerPartnerId).flatMap(d => for { id <- d.publicId; title <- d.externalTitle.toOption } yield Map("id" -> id, "title" -> title))
        val ssps = partnerId.toSeq.flatMap(dao.getSspsDataPerPartnerId).flatMap(s => for { id <- s.publicId; title <- s.externalTitle.toOption } yield Map("id" -> id, "title" -> title))
        JsonUtil.toJson(Map("dsps" -> dsps, "ssps" -> ssps))
          .fold[UserActionResult](e => EntitiesOperationFailedError(e), UserActionSuccess)
      case _ => InvalidOperationError
    }
}
