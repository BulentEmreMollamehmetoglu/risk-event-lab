package dev.riskeventlab;
import java.util.concurrent.Executors;
import java.util.List;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.*;
import static org.junit.jupiter.api.Assertions.assertEquals;

@SpringBootTest(properties={"spring.datasource.url=${risk.test.datasource:jdbc:h2:mem:risk-tests;DB_CLOSE_DELAY=-1}","spring.datasource.username=${risk.test.username:sa}","spring.sql.init.mode=always","risk.max-pending=8"})
@AutoConfigureMockMvc
class RiskEventTest {
 @Autowired MockMvc http;
 String event(String id,String account,String minute,int credits) {
  return "{\"eventId\":\""+id+"\",\"accountId\":\""+account+"\",\"occurredAt\":\"2026-01-01T12:"+minute+":00Z\",\"credits\":"+credits+"}";
 }
 void ingest(String id,String account,String m,int credits,int expected) throws Exception {
  http.perform(post("/api/events").contentType(MediaType.APPLICATION_JSON).content(event(id,account,m,credits))).andExpect(status().is(expected));
 }
 void drain() throws Exception { http.perform(post("/api/worker/drain?limit=100")).andExpect(status().isOk()); }
 void score(String id,int count,int sum,boolean flagged) throws Exception {
  http.perform(get("/api/events/"+id+"/score")).andExpect(status().isOk()).andExpect(jsonPath("$.windowCount").value(count)).andExpect(jsonPath("$.windowCredits").value(sum)).andExpect(jsonPath("$.flagged").value(flagged));
 }
 void review(String id,int rev,String decision,int statusCode) throws Exception {
  http.perform(post("/api/cases/"+id+"/review").contentType(MediaType.APPLICATION_JSON).content("{\"expectedRevision\":"+rev+",\"decision\":\""+decision+"\",\"note\":\"Synthetic analyst observation\"}")).andExpect(status().is(statusCode));
 }
 @Test void duplicateRequiresIdenticalPayload() throws Exception {
  ingest("dup","acct-dup","00",4,201); ingest("dup","acct-dup","00",4,200); ingest("dup","acct-dup","00",7,409);
  drain(); score("dup",1,4,false);
 }
 @Test void eventTimeBackfillChangesLaterWindow() throws Exception {
  ingest("late3","acct-late","05",4,201); drain(); score("late3",1,4,false);
  ingest("late1","acct-late","01",4,201); ingest("late2","acct-late","02",4,201);
  drain(); score("late3",3,12,true); score("late1",1,4,false); score("late2",2,8,false);
 }
 @Test void windowBoundaryInclusiveAndNoFutureLeak() throws Exception {
  ingest("bound0","acct-bound","00",4,201); ingest("bound1","acct-bound","05",4,201);
  ingest("bound2","acct-bound","06",4,201); ingest("other","acct-other","04",999,201);
  drain(); score("bound0",1,4,false); score("bound1",2,8,false); score("bound2",2,8,false);
 }
 @Test void sameTimestampDeterministic() throws Exception {
  ingest("tie1","acct-tie","03",6,201); drain(); score("tie1",1,6,false);
  ingest("tie2","acct-tie","03",6,201); ingest("tie3","acct-tie","03",1,201); drain();
  score("tie1",3,13,true); score("tie2",3,13,true); score("tie3",3,13,true);
 }
 @Test void outageRollbackAndRetry() throws Exception {
  drain(); ingest("failure","acct-fail","01",1,201);
  http.perform(post("/api/worker/drain?limit=1&simulateFailure=true")).andExpect(status().isServiceUnavailable());
  http.perform(get("/api/events/failure/score")).andExpect(status().isNotFound());
  http.perform(get("/api/metrics")).andExpect(jsonPath("$.pending").value(1));
  http.perform(post("/api/worker/drain?limit=1")).andExpect(jsonPath("$.processed").value(1));
  score("failure",1,1,false);
 }
 @Test void boundedDrainLeavesRemainingWork() throws Exception {
  drain(); ingest("batch1","acct-batch","01",1,201); ingest("batch2","acct-batch","02",1,201);
  http.perform(post("/api/worker/drain?limit=1")).andExpect(jsonPath("$.processed").value(1)).andExpect(jsonPath("$.pending").value(1));
  http.perform(post("/api/worker/drain?limit=0")).andExpect(status().isBadRequest()); drain();
 }
 @Test void analystDecisionsPreservedAndBackfillReopensCase() throws Exception {
  ingest("review1","acct-review","01",4,201); drain(); ingest("review2","acct-review","02",4,201); drain();
  ingest("review3","acct-review","03",4,201); drain();
  review("review3",1,"DISMISS",200); review("review3",1,"CONFIRM",409);
  ingest("review0","acct-review","00",1,201); drain();
  http.perform(get("/api/events/review3/score")).andExpect(jsonPath("$.revision").value(2)).andExpect(jsonPath("$.reviewState").value("NEEDS_REVIEW"));
  review("review3",1,"CONFIRM",409); review("review3",2,"CONFIRM",200);
  http.perform(get("/api/cases/review3/audit")).andExpect(jsonPath("$.length()").value(2)).andExpect(jsonPath("$[0].decision").value("DISMISS")).andExpect(jsonPath("$[1].decision").value("CONFIRM"));
 }
 @Test void queueBackpressureAllowsRetryAfterDraining() throws Exception {
  drain();
  for(int i=0;i<8;i++)ingest("cap"+i,"acct-cap","00",1,201);
  ingest("cap0","acct-cap","00",1,200);
  ingest("cap8","acct-cap","00",1,503);
  http.perform(post("/api/worker/drain?limit=1")).andExpect(jsonPath("$.pending").value(7));
  ingest("cap8","acct-cap","00",1,201); drain();
  score("cap8",9,9,false);
 }
 @Test void invalidInputRejected() throws Exception {
  ingest("invalid","acct-invalid","00",-1,400);
  http.perform(post("/api/events").contentType(MediaType.APPLICATION_JSON).content("{}")).andExpect(status().isBadRequest());
 }
 @Test void concurrentDuplicateCommittedOnce() throws Exception {
  try(var pool=Executors.newFixedThreadPool(2)) {
   var results=pool.invokeAll(List.of(
     ()->http.perform(post("/api/events").contentType(MediaType.APPLICATION_JSON).content(event("race","acct-race","00",2))).andReturn().getResponse().getStatus(),
     ()->http.perform(post("/api/events").contentType(MediaType.APPLICATION_JSON).content(event("race","acct-race","00",2))).andReturn().getResponse().getStatus()
   ));
   assertEquals(List.of(200,201),java.util.stream.Stream.of(results.get(0).get(),results.get(1).get()).sorted().toList());
  }
  drain(); score("race",1,2,false);
 }
}
