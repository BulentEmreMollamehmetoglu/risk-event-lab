package dev.riskeventlab;

import java.util.List;
import java.util.Map;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

@RestController @RequestMapping("/api")
public class RiskController{
 private final RiskService risk;
 RiskController(RiskService risk){this.risk=risk;}
 @PostMapping("/events")
 ResponseEntity<RiskService.Receipt> event(@RequestBody RiskService.Event input){
  var r=risk.ingest(input);return ResponseEntity.status(r.duplicate()?200:201).body(r);
 }
 @GetMapping("/events/{id}/score") RiskService.Score score(@PathVariable String id){return risk.score(id);}
 @PostMapping("/worker/drain")
 RiskService.Drain drain(@RequestParam(defaultValue="100")int limit,@RequestParam(defaultValue="false")boolean simulateFailure){return risk.drain(limit,simulateFailure);}
 @GetMapping("/cases") List<RiskService.Score> cases(){return risk.cases();}
 @PostMapping("/cases/{id}/review") RiskService.Score review(@PathVariable String id,@RequestBody RiskService.Review input){return risk.review(id,input);}
 @GetMapping("/cases/{id}/audit") List<RiskService.Audit> audit(@PathVariable String id){return risk.audit(id);}
 @GetMapping("/metrics") Map<String,Long> metrics(){return risk.metrics();}
 @GetMapping("/health") Map<String,String> health(){risk.pending();return Map.of("status","UP");}
 @ExceptionHandler(ResponseStatusException.class) ResponseEntity<Map<String,String>> handle(ResponseStatusException e){
  return ResponseEntity.status(e.getStatusCode()).body(Map.of("error",e.getReason()));
 }
}
