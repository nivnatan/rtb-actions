package com.rtb.admin.utils.counters

import com.common.utils.counters.Counter

/**
  * Created by niv on 12/13/2021
  */
object Counters {

  case object RtbActionsRouteRequestsCount                      extends Counter("RtbActionsRouteRequestsCount")
  case object RtbActionsRouteErrorsCount                        extends Counter("RtbActionsRouteErrorsCount")
  case object RtbActionsBucketReplaceRequestsSuccessCount       extends Counter("RtbActionsBucketReplaceRequestsSuccessCount")
  case object RtbActionsBucketReplaceRequestsFailureCount       extends Counter("RtbActionsBucketReplaceRequestsFailureCount")
  case object RtbActionsBucketAddRequestsSuccessCount           extends Counter("RtbActionsBucketAddRequestsSuccessCount")
  case object RtbActionsBucketAddRequestsFailureCount           extends Counter("RtbActionsBucketAddRequestsFailureCount")
  case object RtbActionsBucketDeleteRequestsSuccessCount        extends Counter("RtbActionsBucketDeleteRequestsSuccessCount")
  case object RtbActionsBucketDeleteRequestsFailureCount        extends Counter("RtbActionsBucketDeleteRequestsFailureCount")
  case object RtbActionsDruidPublisherSuccessCount              extends Counter("RtbActionsDruidPublisherSuccessCount")
  case object RtbActionsDruidPublisherFailureCount              extends Counter("RtbActionsDruidPublisherFailureCount")
  case object RtbActionsUsersRouteErrorsCount                   extends Counter("RtbActionsUsersRouteErrorsCount")
  case object RtbActionsUsersRouteRequestsCount                 extends Counter("RtbActionsUsersRouteRequestsCount")
  case object RtbActionsUsersBundlesGetRequestsCount            extends Counter("RtbActionsUsersBundlesGetRequestsCount")
  case object RtbActionsUsersBundlesAddRequestsCount            extends Counter("RtbActionsUsersBundlesAddRequestsCount")
  case object RtbActionsUsersBundlesReplaceRequestsCount        extends Counter("RtbActionsUsersBundlesReplaceRequestsCount")
  case object RtbActionsUsersBundlesDeleteRequestsCount         extends Counter("RtbActionsUsersBundlesDeleteRequestsCount")

  def toSet: Set[Counter] =
    Set(
      RtbActionsRouteRequestsCount,
      RtbActionsRouteErrorsCount,
      RtbActionsBucketReplaceRequestsSuccessCount,
      RtbActionsBucketReplaceRequestsFailureCount,
      RtbActionsBucketAddRequestsSuccessCount,
      RtbActionsBucketAddRequestsFailureCount,
      RtbActionsBucketDeleteRequestsSuccessCount,
      RtbActionsBucketDeleteRequestsFailureCount,
      RtbActionsDruidPublisherSuccessCount,
      RtbActionsDruidPublisherFailureCount,
      RtbActionsUsersRouteErrorsCount,
      RtbActionsUsersRouteRequestsCount,
      RtbActionsUsersBundlesGetRequestsCount,
      RtbActionsUsersBundlesAddRequestsCount,
      RtbActionsUsersBundlesReplaceRequestsCount,
      RtbActionsUsersBundlesDeleteRequestsCount
    )
}
