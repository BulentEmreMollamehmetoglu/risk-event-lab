package dev.riskeventlab;

import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.http.HttpStatus;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;
import org.springframework.web.server.ResponseStatusException;

/** Synthetic event-time signal computation, not a production fraud decision engine. */
@Service
public class RiskService {
 static final long WINDOW_SECONDS=300;
 static final int DEMO_COUNT=3;
 static final long DEMO_CREDITS=10;
 record Event(String eventId,String accountId,Instant occurredAt,Integer credits) {}
 record Receipt(String eventId,boolean duplicate) {}
 record Score(String eventId,String accountId,Instant occurredAt,long windowCount,long windowCredits,boolean flagged,int revision,String reviewState) {}
 record QueueItem(long sequence,Event event) {}
 record Drain(int processed,long pending) {}
 record Review(Integer expectedRevision,String decision,String note) {}
 record Audit(int revision,String decision,String note,Instant decidedAt) {}
 private final JdbcTemplate db;
 private final TransactionTemplate tx;
 private final int maxPending;
 RiskService(JdbcTemplate db,TransactionTemplate tx,@Value("${risk.max-pending:1000}") int maxPending){
  if(maxPending<1||maxPending>100000)throw new IllegalArgumentException("risk.max-pending must be 1–100000");
  this.db=db;this.tx=tx;this.maxPending=maxPending;
 }
 private static final RowMapper<Event> EVENT=(r,n)->new Event(r.getString("event_id"),r.getString("account_id"),r.getObject("occurred_at",OffsetDateTime.class).toInstant(),r.getInt("credits"));
 private static final RowMapper<Score> SCORE=(r,n)->new Score(r.getString("event_id"),r.getString("account_id"),r.getObject("occurred_at",OffsetDateTime.class).toInstant(),r.getLong("window_count"),r.getLong("window_credits"),r.getBoolean("flagged"),r.getInt("revision"),r.getString("review_state"));
 private static final String SCORE_QUERY="""
  SELECT s.event_id,e.account_id,e.occurred_at,s.window_count,s.window_credits,s.flagged,s.revision,s.review_state
  FROM risk_score s JOIN reward_event e ON s.event_id=e.event_id
  """;
 static ResponseStatusException error(HttpStatus code,String msg){return new ResponseStatusException(code,msg);}
 static void id(String x){if(x==null||!x.matches("[A-Za-z0-9_-]{1,64}"))throw error(HttpStatus.BAD_REQUEST,"Invalid identifier.");}
 static OffsetDateTime ts(Instant x){return OffsetDateTime.ofInstant(x,ZoneOffset.UTC);}
 static void validate(Event e){
  if(e==null)throw error(HttpStatus.BAD_REQUEST,"Event required.");
  id(e.eventId());id(e.accountId());
  if(e.occurredAt()==null||e.occurredAt().isBefore(Instant.parse("2000-01-01T00:00:00Z"))||
     !e.occurredAt().isBefore(Instant.parse("2100-01-01T00:00:00Z"))||e.credits()==null||e.credits()<1||e.credits()>1_000_000)
   throw error(HttpStatus.BAD_REQUEST,"Provide a supported timestamp and positive synthetic credits (1–1000000).");
  if(e.occurredAt().getNano()%1_000_000!=0)throw error(HttpStatus.BAD_REQUEST,"Timestamps require millisecond precision or coarser.");
 }

 /** Local single-process lock covers commit. Database keys add protection; cluster concurrency untested. */
 synchronized Receipt ingest(Event input){
  validate(input);
  return tx.execute(status->{
   var old=db.query("SELECT * FROM reward_event WHERE event_id=?",EVENT,input.eventId());
   if(!old.isEmpty()){
    if(!old.getFirst().equals(input))throw error(HttpStatus.CONFLICT,"Event ID conflicts with existing immutable content.");
    return new Receipt(input.eventId(),true);
   }
   if(pending()>=maxPending)throw error(HttpStatus.SERVICE_UNAVAILABLE,"Work queue full; retry the same event after draining.");
   db.update("INSERT INTO reward_event(event_id,account_id,occurred_at,credits) VALUES(?,?,?,?)",input.eventId(),input.accountId(),ts(input.occurredAt()),input.credits());
   db.update("INSERT INTO event_work(event_id) VALUES(?)",input.eventId());
   return new Receipt(input.eventId(),false);
  });
 }
 long pending(){return db.queryForObject("SELECT COUNT(*) FROM event_work",Long.class);}
 Score score(String eventId){
  id(eventId);
  var rows=db.query(SCORE_QUERY+" WHERE s.event_id=?",SCORE,eventId);
  if(rows.isEmpty())throw error(HttpStatus.NOT_FOUND,"Score not yet available.");
  return rows.getFirst();
 }
 List<Score> cases(){
  return db.query(SCORE_QUERY+" WHERE s.flagged=TRUE ORDER BY e.occurred_at,e.event_id FETCH FIRST 200 ROWS ONLY",SCORE);
 }
 Map<String,Long> metrics(){
  return Map.of("events",db.queryForObject("SELECT COUNT(*) FROM reward_event",Long.class),
    "pending",pending(),"scored",db.queryForObject("SELECT COUNT(*) FROM risk_score",Long.class),
    "flagged",db.queryForObject("SELECT COUNT(*) FROM risk_score WHERE flagged=TRUE",Long.class),
    "needsReview",db.queryForObject("SELECT COUNT(*) FROM risk_score WHERE review_state='NEEDS_REVIEW'",Long.class),
    "reviews",db.queryForObject("SELECT COUNT(*) FROM review_audit",Long.class));
 }
 /** A late event affects its own window and following event-time windows up to +300 seconds. */
 synchronized Drain drain(int limit,boolean fail){
  if(limit<1||limit>100)throw error(HttpStatus.BAD_REQUEST,"limit must be 1–100.");
  return tx.execute(status->{
   var work=db.query("""
    SELECT w.sequence_no,e.event_id,e.account_id,e.occurred_at,e.credits
    FROM event_work w JOIN reward_event e ON w.event_id=e.event_id
    ORDER BY w.sequence_no FETCH FIRST ? ROWS ONLY
    """,(r,n)->new QueueItem(r.getLong("sequence_no"),EVENT.mapRow(r,n)),limit);
   for(QueueItem item:work){
    Event dirty=item.event();
    var affected=db.query("""
     SELECT * FROM reward_event WHERE account_id=? AND occurred_at>=? AND occurred_at<=?
     ORDER BY occurred_at,event_id
     """,EVENT,dirty.accountId(),ts(dirty.occurredAt()),ts(dirty.occurredAt().plusSeconds(WINDOW_SECONDS)));
    for(Event target:affected)scoreWindow(target);
    if(fail)throw error(HttpStatus.SERVICE_UNAVAILABLE,"Simulated worker outage; transaction rolled back, queue retained.");
    db.update("DELETE FROM event_work WHERE sequence_no=?",item.sequence());
   }
   return new Drain(work.size(),pending());
  });
 }
 private void scoreWindow(Event target){
  long[] evidence=db.queryForObject("""
   SELECT COUNT(*) AS cnt,COALESCE(SUM(credits),0) AS total FROM reward_event
   WHERE account_id=? AND occurred_at>=? AND occurred_at<=?
   """,(r,n)->new long[]{r.getLong("cnt"),r.getLong("total")},target.accountId(),
   ts(target.occurredAt().minusSeconds(WINDOW_SECONDS)),ts(target.occurredAt()));
  boolean flag=evidence[0]>=DEMO_COUNT&&evidence[1]>=DEMO_CREDITS;
  String queue=flag?"NEEDS_REVIEW":"CLEAR";
  var prior=db.query(SCORE_QUERY+" WHERE s.event_id=?",SCORE,target.eventId());
  if(prior.isEmpty())
   db.update("INSERT INTO risk_score(event_id,window_count,window_credits,flagged,revision,review_state) VALUES(?,?,?,?,?,?)",target.eventId(),evidence[0],evidence[1],flag,1,queue);
  else {
   Score old=prior.getFirst();
   if(old.windowCount()!=evidence[0]||old.windowCredits()!=evidence[1]||old.flagged()!=flag)
    db.update("UPDATE risk_score SET window_count=?,window_credits=?,flagged=?,revision=?,review_state=? WHERE event_id=?",
       evidence[0],evidence[1],flag,old.revision()+1,queue,target.eventId());
  }
 }
 synchronized Score review(String eventId,Review input){
  id(eventId);
  if(input==null||input.expectedRevision()==null||input.expectedRevision()<1||input.decision()==null||
    !Set.of("CONFIRM","DISMISS").contains(input.decision())||input.note()==null||input.note().isBlank()||input.note().length()>300)
   throw error(HttpStatus.BAD_REQUEST,"Provide a positive revision, decision and short evidence note.");
  return tx.execute(status->{
   Score old=score(eventId);
   if(!old.flagged()||!old.reviewState().equals("NEEDS_REVIEW")||old.revision()!=input.expectedRevision())
    throw error(HttpStatus.CONFLICT,"Case changed or already reviewed. Reload current evidence.");
   db.update("INSERT INTO review_audit(event_id,revision,decision,note,decided_at) VALUES(?,?,?,?,?)",
    eventId,old.revision(),input.decision(),input.note(),ts(Instant.now()));
   db.update("UPDATE risk_score SET review_state=? WHERE event_id=? AND revision=?",
    input.decision().equals("CONFIRM")?"CONFIRMED":"DISMISSED",eventId,old.revision());
   return score(eventId);
  });
 }
 List<Audit> audit(String id){score(id);return db.query("SELECT revision,decision,note,decided_at FROM review_audit WHERE event_id=? ORDER BY sequence_no",
  (r,n)->new Audit(r.getInt("revision"),r.getString("decision"),r.getString("note"),r.getObject("decided_at",OffsetDateTime.class).toInstant()),id);}
}
