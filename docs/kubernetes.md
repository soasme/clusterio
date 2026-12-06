# Kubernetes

The Helm chart in [`charts/clusterio`](https://github.com/soasme/clusterio/tree/main/charts/clusterio)
runs a cluster on Kubernetes, a node per pod. Build an image with Python,
clusterio and your app, then install the chart from a clone of the
repository:

```sh
helm install shop charts/clusterio \
  --set image.repository=registry.example.com/shop \
  --set image.tag=1.0 \
  --set app=shop.app:main
```

Each pod runs `clusterio run APP`. The chart makes:

- A StatefulSet with a pod per member, `shop-clusterio-0` to `-2`. Each pod's
  name is its node's name, in `CLUSTERIO_NODE`. The pods start in parallel,
  since a node serves nothing until a majority is up.
- A headless Service that gives each pod a stable address,
  `shop-clusterio-0.shop-clusterio.<namespace>.svc.cluster.local:7000`. Every
  pod's `CLUSTERIO_PEERS` names each one at its address.
- A persistent volume per pod, mounted at `/data`, `CLUSTERIO_DATA`. A pod
  that moves or restarts finds its data again.

| Value | Meaning | Default |
| --- | --- | --- |
| `image.repository`, `image.tag` | Your app's image, with clusterio installed | required, `latest` |
| `app` | What each node runs: `clusterio run APP` | `app:main` |
| `members` | The cluster's first members, a pod each | `3` |
| `port` | The port nodes talk on | `7000` |
| `storage.size`, `storage.storageClass` | Each node's volume | `1Gi`, the cluster's default |
| `resources`, `extraEnv`, `nodeSelector`, `tolerations`, `affinity` | As for any pod | none |

`members` names the cluster, as `CLUSTERIO_PEERS` does: keep it for the
cluster's life. A node refuses another whose peers differ, so changing it
on a running cluster stops its nodes from talking to each other. Scaling a
running cluster, by [adding](configuration.md#adding-members) and
[removing](configuration.md#removing-members) members from the chart, is
on the [roadmap](https://github.com/soasme/clusterio/blob/main/ROADMAP.md).
Traffic between nodes is neither authenticated nor encrypted: keep it
inside the cluster's network.
