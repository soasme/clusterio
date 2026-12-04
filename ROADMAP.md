# Roadmap

What is planned next, in no fixed order. What ships moves to
[CHANGELOG.md](CHANGELOG.md).

## Deployment

* **A Helm chart.** Run a cluster on Kubernetes from one chart: a
  StatefulSet with a node per pod, a persistent volume per node for
  `CLUSTERIO_DATA`, and a headless Service whose stable names make
  `CLUSTERIO_PEERS`. Scaling adds or removes members, one at a time.
