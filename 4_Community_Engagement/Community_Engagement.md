RegRush, a Scalable and Fair Course Registration Service
Team: Hetarth, Ameir, Benson, Chaitanya, Subrahmanya
Code: https://github.com/davehetarth/regrush
Problem 
When course registration opens, thousands of students hit the system at the same moment. This leads to crashes, slow responses, unfair access (whoever refreshes fastest wins), and sometimes overbooked sections. Students lose seats they need to graduate on time, and registrars and IT staff deal with manual fixes and complaints. We will build a registration service that stays fast, fair, and correct under these flash-crowd conditions.


Experiment Results- https://docs.google.com/document/d/1esxLiGH_9H2knOQsM_Xe3BjymDXX2XVTL4FN0g23myw/edit?tab=t.0

Three Projects most like us
Distributed Live Chat: By Joseph Perkins, Ashutosh Tyagi, Sai Varshini Thupakula, Sukanya Sudhir Shete
https://piazza.com/class/mtjky38bxxi60o/post/1188
Similarities: Both projects use Locust load testing and sharded/multi-node architectures to measure how system throughput, tail latency (p95/p99), and failure rates behave under heavy concurrent spikes and node failures.
Differences: Our project focused on strong consistency (CP) via Raft consensus and waiting rooms to prevent overbooking on one host. AP was prioritized here with AWS conflict resolution and multi-master PostSql replication. 
What we learned: The paper seemed to hint that API failures were not actual failures but instead was due to API taking too long to respond and hitting a short timeout limit.   

 PixelCanvas: Xiang Li, Alexandra Descoteaux, William Beeker 
https://piazza.com/class/mtjky38bxxi60o/post/1192
 Similarities : Both are real-time multi-user Go systems behind nginx, with Redis, Prometheus and Grafana. Both handle many users writing to the same small piece of state at once (a pixel, or a course's last seats)

Different: PixelCanvas can afford to lose a write, because the later pixel simply wins. We can't: two students can never both get the last seat, so we need atomic    claims, idempotent retries and an overbooking audit. 

What we learned: Their event log, which records the value each write replaced, makes every change durable and replayable. Logging each seat claim the same way would let a crashed shard rebuild its bookings, instead of losing them as ours did. 


Course Registration System — Handling the 9:00 AM Rush: By Suyash Muley, Santosh Sunkara, Sameep Sawant
GitHub Repository
Similarities: Both projects address concurrent course registration, prevent overbooking, compare concurrency control strategies, and evaluate horizontal scaling, latency, throughput, and failure recovery under heavy traffic.
Differences: Our project focused on distributed admission control, queue fairness, sharded inventory, and Raft-based replication. Their project focused on PostgreSQL concurrency control, Redis caching, and transactional waitlist management, with additional experiments conducted on AWS using Terraform.
What we learned: Their experiments reinforced our observation that adding application instances does not necessarily improve throughput when shared resources become bottlenecks. Their results also demonstrated how caching can significantly reduce latency at the cost of potentially serving stale inventory information.
