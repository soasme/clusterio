# Roadmap

What is planned next, in no fixed order. What ships moves to
[CHANGELOG.md](CHANGELOG.md).

## Deployment

* **Scaling with the Helm chart.** The chart runs a cluster of a fixed
  size. Scaling the StatefulSet should add or remove members, one at a
  time: a pod past the first members joins, and is added once it is up.
