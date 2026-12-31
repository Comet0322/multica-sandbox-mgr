# Queue observation before pod registration

A leader can read demand for any served workspace. When the daemon has
registered a runtime kind, the read uses those registered IDs. Otherwise
the manager asks Multica for the authenticated account and its own runtimes
in the workspace. Only local, profile-free rows for the exact daemon ID of
the kind qualify. A configured provider list must be present in full. With
no list configured, the unique providers on that daemon are the discovered
set. The manager configuration maps each kind to its backing.

A read requires every matched runtime to answer. Missing rows, ambiguity,
API errors and expired results leave the queue unknown. A successful empty
read means no tasks were queued on those IDs. Dispatched rows are not
counted as queued demand. The scheduler reads up to eight targets in
parallel with a 100 ms target deadline and a 200 ms batch deadline. It
refreshes new registrations before selecting work and discards replies
from superseded workspace and registration revisions. Observations expire
after one dispatch interval plus the batch deadline.

Demand counts toward warm capacity and uses the existing fair order. Before
retiring a pod for unclaimed demand the manager rereads the recipient queue
and runs selection again with current capacity and pod eligibility. The
upstream claim still requires real registration for the requested kind and
the existing pod-generation, readiness and runtime filters. The upstream
claim transaction and the manager dispatch record still determine whether
a task is delivered. API reads and subsequent Kubernetes actions have no
shared transaction, so cancellation can still race a confirmed retirement.
