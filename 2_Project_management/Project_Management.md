PROJECT MANAGEMENT
Initial design
We started from one problem: when registration opens, thousands of students hit the system at once, and it has to stay fast, fair, and correct. Our proposal split RegRush into three parts, each matching one property we wanted. A virtual waiting room would provide fairness by admitting students in roughly arrival order. A sharded seat inventory would provide correctness and throughput by spreading courses across nodes without ever overbooking. Raft replication would provide fault tolerance by keeping seat state alive when a node fails. Each part got its own experiment, plus two supporting roles: load generation and fault injection, and deployment and observability. The original plan also included Kubernetes, a separate database and queue, and three concurrency strategies for the inventory: locking, optimistic concurrency, and seat escrow.
Breaking down the problem
We gave each component a single owner so work could happen in parallel:
Hetarth: sharded seat inventory and concurrency control (Experiment 2)
Ameir: virtual waiting room and admission control (Experiment 1)
Benson: Raft replication and leader failover (Experiment 3)
Chaitanya: load simulation, fault injection, and test harness
Subrahmanya: observability (Prometheus/Grafana), deployment, and integration
The main decision that made parallel work possible was fixing the interfaces between components early. The waiting room and the inventory agreed on a single endpoint, POST /register, with a fixed request format (request_id, student_id, course_id, arrival_ts) and three possible responses (SUCCESS, FULL, RETRY). Once that was settled, the inventory could be built and tested by sending requests to it directly, and the waiting room could be built against the same contract without waiting for it. Every request also carried a request_id, so retries could never book a seat twice. That one decision simplified the waiting room, the router, and the failure tests.
We kept everything in one GitHub repository with a folder per component (inventory, waitingroom, raft, loadtest, deploy, docs). Each person worked on their own branch and merged through pull requests, so the commit and PR history shows who built what. The team communicated on Microsoft Teams, with weekly calls and extra calls for integration.
How the project progressed
November 7: proposal finished. Problem, architecture, roles, three experiments, and metrics defined.
November 21: research phase complete. Each member had investigated their area (queueing options, sharding and concurrency strategies, Raft libraries, Locust, Prometheus/Grafana), and we estimated each person was about 30% through their work.
Late November to early December: implementation slipped behind the charter's timeline. By December 3, with 11 days left, little code had been written, and a teammate raised this in the group chat. We responded with a compressed plan: lock the tech stack, build the core components in parallel, integrate around December 8, then run experiments.
December 3–4: the team chose Go as the shared language, agreed on the waiting room to inventory interface, and merged the first version of the inventory (locking and optimistic concurrency, idempotent retries, an audit endpoint). Sharding, a router, and Prometheus metrics were added the same day.
December 11: Experiment 2 was completed: 126 trials across two configurations, with results and charts committed to the repository.
December 12–13: Subrahmanya merged the integrated Docker deployment (nginx, Redis, scalable waiting rooms, inventory shards, Prometheus, Grafana) and validated it with 1, 2 and 4 waiting-room nodes. Benson ran the Raft leader-failure experiment with several election timeouts. Ameir ran the waiting-room fairness experiment (Experiment 5): 54 runs comparing one shared Redis queue against a separate queue in each waiting room, with 1, 2 and 4 rooms. Throughput scaled with the number of rooms in both modes, the shared queue kept students in exact arrival order in every run, and separate queues reordered students by up to 574 places. Chaitanya added the Locust load generator used for the deployment and failover tests, restored Raft wiring that an earlier merge had dropped, and ran the end-to-end leader-failure experiment (Experiment 4), in which no student failed or lost a seat with Raft.
Changes from the original design
Kubernetes was replaced with Docker Compose to save setup time in the final two weeks.
Seat escrow was deferred to future work. The decision was based on data: in Experiment 2, end-to-end throughput did not drop when all demand hit a single course, and therefore a single shard. That shows the shard was not the bottleneck, so escrow's added complexity would not have produced a measurable gain.
A router was added in front of the inventory shards, so the waiting room only needs one address and never has to know which shard owns a course.
Problems encountered
Schedule slip. Research took longer than planned, and building started about two weeks late. Fixing interfaces early and building components in parallel is what made the deadline recoverable.
Team size. The course specifies 3–4 members and we had 5, so roles had to be split more finely, which increased coordination and integration work.
Integration mismatches. Components built separately did not always line up. For example, the Raft cluster script used command-line flags that were not yet registered in the inventory's main program on main. Code that touches another person's component therefore needed a review before merging.
Toolchain drift. Adding the Prometheus client library raised the required Go version from 1.22 to 1.26, which broke the Docker build until the Dockerfile was updated. Teammates also needed the newer Go version locally.
Creating realistic contention. Early tests with curl produced zero optimistic-concurrency conflicts, because requests arrived too slowly to overlap. We needed a dedicated benchmark to produce real contention, which led to one of Experiment 2's main findings: HTTP handling, not the seat counter, is the end-to-end bottleneck.
Volatile state. Restarting a shard during testing wiped its confirmed bookings, because seat state was held only in memory. This was the concrete motivation for Raft replication in Experiment 3.
Shell and environment issues, such as pasting several server commands into one terminal and Python package installs being blocked, cost time during experiment runs. Writing exact, step-by-step run instructions into the README prevented them from recurring.
What we would do differently
Start implementation in parallel with research instead of after it, using simple stubs that follow the agreed interfaces. Set up continuous integration so a change that breaks another component's tests is caught before it is merged. And schedule integration a full week before the experiments, not just a few days.


