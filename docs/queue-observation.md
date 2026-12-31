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
from superseded workspace and registration revisions. A queue observation
is valid for at most one second from the start of the read. A shorter
dispatch interval plus the batch deadline still applies if it expires
sooner. A claim round may refresh expired observations once before
repeating selection. A missing list leaves demand unknown. Registered
pods can still probe for work on upstream versions without queue reads.

Demand counts toward warm capacity and uses the existing fair order. Before
retiring a pod for unclaimed demand the manager rereads the recipient queue
and runs selection again with current capacity and pod eligibility. The
upstream claim still requires real registration for the requested kind and
the existing pod-generation, readiness and runtime filters. The upstream
claim transaction and the manager dispatch record still determine whether
a task is delivered. API reads and subsequent Kubernetes actions have no
shared transaction, so cancellation can still race a confirmed retirement.
