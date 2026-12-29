package controllers.eventmanagement;

import akka.actor.ActorRef;
import controllers.BaseController;
import controllers.courseenrollment.validator.CourseEnrollmentRequestValidator;
import controllers.eventmanagement.validator.EventRequestValidator;
import org.sunbird.common.exception.ProjectCommonException;
import org.sunbird.common.models.util.ActorOperations;
import org.sunbird.common.models.util.JsonKey;
import org.sunbird.common.models.util.LoggerEnum;
import org.sunbird.common.models.util.ProjectLogger;
import org.sunbird.common.request.Request;
import org.sunbird.common.responsecode.ResponseCode;
import play.mvc.Http;
import play.mvc.Result;

import javax.inject.Inject;
import javax.inject.Named;
import java.util.*;
import java.util.concurrent.CompletionStage;

public class EventController extends BaseController {

    @Inject
    @Named("event-management-actor")
    private ActorRef actorRef;

    private CourseEnrollmentRequestValidator validator = new CourseEnrollmentRequestValidator();

    public CompletionStage<Result> discard(String id, Http.Request httpRequest) {
        ProjectLogger.log(
                "Discard event method is called = " + httpRequest.body().asJson(),
                LoggerEnum.DEBUG.name());
        return handleRequest(
                actorRef,
                ActorOperations.DELETE_EVENT.getValue(),
                httpRequest.body().asJson(),
                (request) -> {
                    ((Request) request).getRequest().put("identifier", id);
                    EventRequestValidator.validateFixedBatchId((Request) request);
                    return null;
                },
                httpRequest);
    }

    public CompletionStage<Result> getEnrolledEventsList(String uid, Http.Request httpRequest, boolean isPrivate) {
        return handleRequest(actorRef, "listEnrol",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    Map<String, String[]> queryParams = new HashMap<>(httpRequest.queryString());
                    String userId = (String) request.getContext().getOrDefault(JsonKey.REQUESTED_FOR, request.getContext().get(JsonKey.REQUESTED_BY));
                    if (isPrivate) {
                        userId = uid;
                    }
                    validator.validateRequestedBy(userId);
                    if(!userId.equalsIgnoreCase(uid)){
                        ProjectLogger.log("UserId in path and auth token are not same", LoggerEnum.INFO.name());
                        throw new ProjectCommonException(ResponseCode.unAuthorized.getErrorCode(),
                                ResponseCode.unAuthorized.getErrorMessage(),
                                ResponseCode.UNAUTHORIZED.getResponseCode());
                    }
                    request.getContext().put(JsonKey.USER_ID, userId);
                    request.getRequest().put(JsonKey.USER_ID, userId);

                    request
                            .getContext()
                            .put(JsonKey.URL_QUERY_STRING, getQueryString(queryParams));
                    request
                            .getContext()
                            .put(JsonKey.BATCH_DETAILS, httpRequest.queryString().get(JsonKey.BATCH_DETAILS));
                    if (queryParams.containsKey("cache")) {
                        request.getContext().put("cache", Boolean.parseBoolean(queryParams.get("cache")[0]));
                    } else
                        request.getContext().put("cache", true);
                    return null;
                },
                null,
                null,
                getAllRequestHeaders((httpRequest)),
                false,
                httpRequest);
    }
    public CompletionStage<Result> getEnrolledEventsList_v1(String uid, Http.Request httpRequest) {
        return getEnrolledEventsList(uid, httpRequest, false);
    }

    public CompletionStage<Result> privateGetEnrolledEventsList_v1(String uid, Http.Request httpRequest) {

        Map<String, String[]> queryParams = new HashMap<>(httpRequest.queryString());
        if (queryParams.containsKey(JsonKey.EVENT_ID) && queryParams.containsKey(JsonKey.BATCH_ID)) {
            return getEnrolledEvent(uid, httpRequest, true);
        }
        return getEnrolledEventsList(uid, httpRequest, true);
    }

    public CompletionStage<Result> getUserEnrolledEventsList(String uid, Http.Request httpRequest) {
        return handleRequest(actorRef, "userEnrolList",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    String userId = (String) request.getContext().getOrDefault(JsonKey.REQUESTED_FOR, request.getContext().get(JsonKey.REQUESTED_BY));
                    validator.validateRequestedBy(userId);
                    if(!userId.equalsIgnoreCase(uid)){
                        ProjectLogger.log("UserId in path and auth token are not same", LoggerEnum.INFO.name());
                        throw new ProjectCommonException(ResponseCode.unAuthorized.getErrorCode(),
                                ResponseCode.unAuthorized.getErrorMessage(),
                                ResponseCode.UNAUTHORIZED.getResponseCode());
                    }
                    request.getContext().put(JsonKey.USER_ID, userId);
                    request.getRequest().put(JsonKey.USER_ID, userId);
                    validator.validateEnrollListRequest(request);
                    return null;
                },
                getAllRequestHeaders((httpRequest)),
                httpRequest);
    }

    public CompletionStage<Result> getEnrolledEvent(String uid, Http.Request httpRequest) {
        return getEnrolledEvent(uid, httpRequest, false);
    }

    public CompletionStage<Result> getEnrolledEvent(String uid, Http.Request httpRequest, boolean isPrivate) {
        return handleRequest(actorRef, "getEnrol",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    Map<String, String[]> queryParams = new HashMap<>(httpRequest.queryString());
                    if (queryParams.containsKey("eventId")) {
                        String eventId = queryParams.get("eventId")[0]; // Single eventId
                        request.put("eventId", eventId);
                    }
                    // Extract 'batchId' as a single value, not a list
                    if (queryParams.containsKey(JsonKey.BATCH_ID)) {
                        String batchId = queryParams.get(JsonKey.BATCH_ID)[0]; // Single batchId
                        request.put(JsonKey.BATCH_ID, batchId);
                    }
                    String userId = (String) request.getContext().getOrDefault(JsonKey.REQUESTED_FOR, request.getContext().get(JsonKey.REQUESTED_BY));
                    if (isPrivate) {
                        userId = uid;
                    }
                    validator.validateRequestedBy(userId);
                    if(!userId.equalsIgnoreCase(uid)){
                        ProjectLogger.log("UserId in path and auth token booleanare not same", LoggerEnum.INFO.name());
                        throw new ProjectCommonException(ResponseCode.unAuthorized.getErrorCode(),
                                ResponseCode.unAuthorized.getErrorMessage(),
                                ResponseCode.UNAUTHORIZED.getResponseCode());
                    }
                    request.getContext().put(JsonKey.USER_ID, userId);
                    request.getRequest().put(JsonKey.USER_ID, userId);

                    request
                            .getContext()
                            .put(JsonKey.URL_QUERY_STRING, getQueryString(queryParams));
                    request
                            .getContext()
                            .put(JsonKey.BATCH_DETAILS, httpRequest.queryString().get(JsonKey.BATCH_DETAILS));
                    if (queryParams.containsKey("cache")) {
                        request.getContext().put("cache", Boolean.parseBoolean(queryParams.get("cache")[0]));
                    } else
                        request.getContext().put("cache", true);
                    return null;
                },
                null,
                null,
                getAllRequestHeaders((httpRequest)),
                false,
                httpRequest);
    }

    public CompletionStage<Result> getUserEventState(Http.Request httpRequest) {
        return handleRequest(actorRef, "getEventState",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    Map<String, String[]> queryParams = new HashMap<>(httpRequest.queryString());
                    if (queryParams.containsKey("eventId")) {
                        String eventId = queryParams.get("eventId")[0]; // Single eventId
                        request.put("eventId", eventId);
                    }
                    // Extract 'batchId' as a single value, not a list
                    if (queryParams.containsKey(JsonKey.BATCH_ID)) {
                        String batchId = queryParams.get(JsonKey.BATCH_ID)[0]; // Single batchId
                        request.put(JsonKey.BATCH_ID, batchId);
                    }
                    String userId = (String) request.getContext().getOrDefault(JsonKey.REQUESTED_FOR, request.getContext().get(JsonKey.REQUESTED_BY));
                    validator.validateRequestedBy(userId);
                    request.getContext().put(JsonKey.USER_ID, userId);
                    request.put(JsonKey.USER_ID, userId);


                    request
                            .getContext()
                            .put(JsonKey.URL_QUERY_STRING, getQueryString(queryParams));
                    request
                            .getContext()
                            .put(JsonKey.BATCH_DETAILS, httpRequest.queryString().get(JsonKey.BATCH_DETAILS));
                    if (queryParams.containsKey("cache")) {
                        request.getContext().put("cache", Boolean.parseBoolean(queryParams.get("cache")[0]));
                    } else
                        request.getContext().put("cache", true);
                    return null;
                },
                null,
                null,
                getAllRequestHeaders((httpRequest)),
                false,
                httpRequest);
    }

    public CompletionStage<Result> getTrendingEvent(Http.Request httpRequest) {
        return handleRequest(actorRef, "getTrendingEvent",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    String userId = (String) request.getContext().getOrDefault(JsonKey.REQUESTED_FOR, request.getContext().get(JsonKey.REQUESTED_BY));
                    validator.validateRequestedBy(userId);
                    request.getContext().put(JsonKey.USER_ID, userId);
                    request.getRequest().put(JsonKey.USER_ID, userId);

                    return null;
                },
                null,
                null,
                getAllRequestHeaders((httpRequest)),
                false,
                httpRequest);
    }

    public CompletionStage<Result> getFeatureEvent(Http.Request httpRequest) {
        return handleRequest(actorRef, "getFeatureEvent",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    return null;
                },
                null,
                null,
                getAllRequestHeaders((httpRequest)),
                false,
                httpRequest);
    }

    public CompletionStage<Result> getEnrolledEventsSummary(Http.Request httpRequest) {
        return handleRequest(actorRef, "getEnrolEventSummary",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    Map<String, String[]> queryParams = new HashMap<>(httpRequest.queryString());
                    String userId = (String) request.getContext().getOrDefault(JsonKey.REQUESTED_FOR, request.getContext().get(JsonKey.REQUESTED_BY));
                    validator.validateRequestedBy(userId);
                    request.getContext().put(JsonKey.USER_ID, userId);
                    request.getRequest().put(JsonKey.USER_ID, userId);

                    request
                            .getContext()
                            .put(JsonKey.URL_QUERY_STRING, getQueryString(queryParams));
                    request
                            .getContext()
                            .put(JsonKey.BATCH_DETAILS, httpRequest.queryString().get(JsonKey.BATCH_DETAILS));
                    if (queryParams.containsKey("cache")) {
                        request.getContext().put("cache", Boolean.parseBoolean(queryParams.get("cache")[0]));
                    } else {
                        request.getContext().put("cache", true);
                    }

                    if (queryParams.containsKey("retiredCoursesEnabled")) {
                        request.getRequest().put("retiredCoursesEnabled", Boolean.parseBoolean(queryParams.get("retiredCoursesEnabled")[0]));
                    }
                    
                    return null;
                },
                null,
                null,
                getAllRequestHeaders((httpRequest)),
                false,
                httpRequest);
    }

    public CompletionStage<Result> getUserEnrolledEventsListBasedOnEventTypes(
            String uid, Http.Request httpRequest) {
        return handleRequest(
                actorRef,
                "userEnrolListByEventTypes",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    String userId =
                            (String)
                                    request
                                            .getContext()
                                            .getOrDefault(
                                                    JsonKey.REQUESTED_FOR, request.getContext().get(JsonKey.REQUESTED_BY));
                    validator.validateRequestedBy(userId);
                    if(!userId.equalsIgnoreCase(uid)){
                        ProjectLogger.log("UserId in path and auth token are not same", LoggerEnum.INFO.name());
                        throw new ProjectCommonException(ResponseCode.unAuthorized.getErrorCode(),
                                ResponseCode.unAuthorized.getErrorMessage(),
                                ResponseCode.UNAUTHORIZED.getResponseCode());
                    }
                    request.getContext().put(JsonKey.USER_ID, userId);
                    request.getRequest().put(JsonKey.USER_ID, userId);
                    validator.validateEnrollListRequest(request);
                    return null;
                },
                getAllRequestHeaders((httpRequest)),
                httpRequest);
    }

    /**
     * Same as {@link #getUserEnrolledEventsList(String, Http.Request)} but never reads the
     * userId from the request at all (no uid path param): userId always comes from the
     * verified token, mirroring the existing /ngo wrapper pattern.
     */
    public CompletionStage<Result> getUserEnrolledEventsListNgo(Http.Request httpRequest) {
        return handleRequest(actorRef, "userEnrolList",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    String userId = (String) request.getContext().getOrDefault(JsonKey.REQUESTED_FOR, request.getContext().get(JsonKey.REQUESTED_BY));
                    validator.validateRequestedBy(userId);
                    request.getContext().put(JsonKey.USER_ID, userId);
                    request.getRequest().put(JsonKey.USER_ID, userId);
                    validator.validateEnrollListRequest(request);
                    return null;
                },
                getAllRequestHeaders((httpRequest)),
                httpRequest);
    }

    /**
     * Same as {@link #getEnrolledEvent(String, Http.Request)} but never reads the userId from
     * the request at all (no uid path param): userId always comes from the verified token,
     * mirroring the existing /ngo wrapper pattern.
     */
    public CompletionStage<Result> getEnrolledEventNgo(Http.Request httpRequest) {
        return handleRequest(actorRef, "getEnrol",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    Map<String, String[]> queryParams = new HashMap<>(httpRequest.queryString());
                    if (queryParams.containsKey(JsonKey.EVENT_ID)) {
                        String eventId = queryParams.get(JsonKey.EVENT_ID)[0]; // Single eventId
                        request.put(JsonKey.EVENT_ID, eventId);
                    }
                    // Extract 'batchId' as a single value, not a list
                    if (queryParams.containsKey(JsonKey.BATCH_ID)) {
                        String batchId = queryParams.get(JsonKey.BATCH_ID)[0]; // Single batchId
                        request.put(JsonKey.BATCH_ID, batchId);
                    }
                    String userId = (String) request.getContext().getOrDefault(JsonKey.REQUESTED_FOR, request.getContext().get(JsonKey.REQUESTED_BY));
                    validator.validateRequestedBy(userId);
                    request.getContext().put(JsonKey.USER_ID, userId);
                    request.getRequest().put(JsonKey.USER_ID, userId);

                    request
                            .getContext()
                            .put(JsonKey.URL_QUERY_STRING, getQueryString(queryParams));
                    request
                            .getContext()
                            .put(JsonKey.BATCH_DETAILS, httpRequest.queryString().get(JsonKey.BATCH_DETAILS));
                    if (queryParams.containsKey("cache")) {
                        request.getContext().put("cache", Boolean.parseBoolean(queryParams.get("cache")[0]));
                    } else
                        request.getContext().put("cache", true);
                    return null;
                },
                null,
                null,
                getAllRequestHeaders((httpRequest)),
                false,
                httpRequest);
    }

    /**
     * Same as {@link #getUserEnrolledEventsListBasedOnEventTypes(String, Http.Request)} but
     * never reads the userId from the request at all (no uid path param): userId always comes
     * from the verified token, mirroring the existing /ngo wrapper pattern.
     */
    public CompletionStage<Result> getUserEnrolledEventsListBasedOnEventTypesNgo(
            Http.Request httpRequest) {
        return handleRequest(
                actorRef,
                "userEnrolListByEventTypes",
                httpRequest.body().asJson(),
                (req) -> {
                    Request request = (Request) req;
                    String userId =
                            (String)
                                    request
                                            .getContext()
                                            .getOrDefault(
                                                    JsonKey.REQUESTED_FOR, request.getContext().get(JsonKey.REQUESTED_BY));
                    validator.validateRequestedBy(userId);
                    request.getContext().put(JsonKey.USER_ID, userId);
                    request.getRequest().put(JsonKey.USER_ID, userId);
                    validator.validateEnrollListRequest(request);
                    return null;
                },
                getAllRequestHeaders((httpRequest)),
                httpRequest);
    }

}
