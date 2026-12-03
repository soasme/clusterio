# Roadmap

What is planned next, in no fixed order. What ships moves to
[CHANGELOG.md](CHANGELOG.md).

## Deployment

* **A Helm chart.** Run a cluster on Kubernetes from one chart: a
  StatefulSet with a node per pod, a persistent volume per node for
  `CLUSTERIO_DATA`, and a headless Service whose stable names make
  `CLUSTERIO_PEERS`. Scaling up adds members, one at a time.

## Membership

* **Followers.** Nodes that receive the log and serve reads, but neither
  vote nor count in a majority: more readers, and nodes far away, without a
  larger or slower majority. A follower can later be made a member.
* **Removing members.** One at a time, as members are added; a leader that
  removes itself steps down once the change commits, and a removed node no
  longer disrupts elections (Ongaro's dissertation, §4.2.3).
