package controllers.eventmanagement;

import static util.TestUtil.mapToJson;

import actors.DummyActor;
import com.fasterxml.jackson.databind.JsonNode;
import controllers.BaseApplicationTest;
import java.util.HashMap;
import java.util.Map;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.sunbird.common.models.util.JsonKey;
import play.libs.Json;
import play.mvc.Http;
import play.mvc.Result;
import play.test.Helpers;
import util.ACTOR_NAMES;
import util.RequestInterceptor;

/** Covers the VOLUNTEER-role /ngo wrapper routes added to EventController. */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.security.*", "jdk.internal.reflect.*",
        "sun.security.ssl.*", "javax.net.ssl.*", "javax.crypto.*",
        "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
public class EventControllerTest extends BaseApplicationTest {

  String USER_EVENTS_LIST_NGO_URL = "/v1/user/ngo/events/list";
  String USER_EVENTS_LIST_BY_TYPE_NGO_URL = "/v2/user/ngo/events/list";
  String USER_EVENT_READ_NGO_URL = "/v1/user/ngo/event";

  @Before
  public void before() {
    setup(ACTOR_NAMES.EVENT_MANAGEMENT_ACTOR, DummyActor.class);
  }

  @Test
  public void testGetUserEnrolledEventsListNgoSuccess() {
    JsonNode json = createEnrollListRequest("All");
    Http.RequestBuilder req =
        new Http.RequestBuilder().uri(USER_EVENTS_LIST_NGO_URL).bodyJson(json).method("POST");
    Result result = Helpers.route(application, req);
    Assert.assertEquals(200, result.status());
  }

  @Test
  public void testGetUserEnrolledEventsListNgoFailureWithoutToken() {
    PowerMockito.when(RequestInterceptor.verifyRequestData(Mockito.any())).thenReturn(JsonKey.ANONYMOUS);
    JsonNode json = createEnrollListRequest("All");
    Http.RequestBuilder req =
        new Http.RequestBuilder().uri(USER_EVENTS_LIST_NGO_URL).bodyJson(json).method("POST");
    Result result = Helpers.route(application, req);
    Assert.assertEquals(401, result.status());
  }

  @Test
  public void testGetUserEnrolledEventsListByEventTypesNgoSuccess() {
    JsonNode json = createEnrollListRequest("All");
    Http.RequestBuilder req =
        new Http.RequestBuilder().uri(USER_EVENTS_LIST_BY_TYPE_NGO_URL).bodyJson(json).method("POST");
    Result result = Helpers.route(application, req);
    Assert.assertEquals(200, result.status());
  }

  @Test
  public void testGetUserEnrolledEventsListByEventTypesNgoFailureWithoutToken() {
    PowerMockito.when(RequestInterceptor.verifyRequestData(Mockito.any())).thenReturn(JsonKey.ANONYMOUS);
    JsonNode json = createEnrollListRequest("All");
    Http.RequestBuilder req =
        new Http.RequestBuilder().uri(USER_EVENTS_LIST_BY_TYPE_NGO_URL).bodyJson(json).method("POST");
    Result result = Helpers.route(application, req);
    Assert.assertEquals(401, result.status());
  }

  @Test
  public void testGetEnrolledEventNgoSuccess() {
    Http.RequestBuilder req = new Http.RequestBuilder().uri(USER_EVENT_READ_NGO_URL).method("GET");
    Result result = Helpers.route(application, req);
    Assert.assertEquals(200, result.status());
  }

  @Test
  public void testGetEnrolledEventNgoFailureWithoutToken() {
    PowerMockito.when(RequestInterceptor.verifyRequestData(Mockito.any())).thenReturn(JsonKey.ANONYMOUS);
    Http.RequestBuilder req = new Http.RequestBuilder().uri(USER_EVENT_READ_NGO_URL).method("GET");
    Result result = Helpers.route(application, req);
    Assert.assertEquals(401, result.status());
  }

  private JsonNode createEnrollListRequest(String status) {
    Map<String, Object> requestMap = new HashMap<>();
    Map<String, Object> innerMap = new HashMap<>();
    innerMap.put(JsonKey.STATUS, status);
    requestMap.put(JsonKey.REQUEST, innerMap);
    String data = mapToJson(requestMap);
    return Json.parse(data);
  }
}
