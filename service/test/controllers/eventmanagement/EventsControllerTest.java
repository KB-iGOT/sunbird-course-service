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

/** Covers the VOLUNTEER-role /ngo wrapper route added to EventsController. */
@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.security.*", "jdk.internal.reflect.*",
        "sun.security.ssl.*", "javax.net.ssl.*", "javax.crypto.*",
        "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
public class EventsControllerTest extends BaseApplicationTest {

  String EVENT_ENROLL_NGO_URL = "/v2/ngo/event/enroll";

  @Before
  public void before() {
    setup(ACTOR_NAMES.EVENTS_ACTOR, DummyActor.class);
  }

  @Test
  public void testEnrollEventNgoSuccess() {
    JsonNode json = createEnrollRequest();
    Http.RequestBuilder req =
        new Http.RequestBuilder().uri(EVENT_ENROLL_NGO_URL).bodyJson(json).method("POST");
    Result result = Helpers.route(application, req);
    Assert.assertEquals(200, result.status());
  }

  @Test
  public void testEnrollEventNgoFailureWithoutToken() {
    PowerMockito.when(RequestInterceptor.verifyRequestData(Mockito.any())).thenReturn(JsonKey.ANONYMOUS);
    JsonNode json = createEnrollRequest();
    Http.RequestBuilder req =
        new Http.RequestBuilder().uri(EVENT_ENROLL_NGO_URL).bodyJson(json).method("POST");
    Result result = Helpers.route(application, req);
    Assert.assertEquals(401, result.status());
  }

  private JsonNode createEnrollRequest() {
    Map<String, Object> requestMap = new HashMap<>();
    Map<String, Object> innerMap = new HashMap<>();
    innerMap.put(JsonKey.EVENT_ID, "do_event_1");
    innerMap.put(JsonKey.BATCH_ID, "batch_1");
    requestMap.put(JsonKey.REQUEST, innerMap);
    String data = mapToJson(requestMap);
    return Json.parse(data);
  }
}
