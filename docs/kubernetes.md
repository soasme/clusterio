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
| `replicas` | The pods: scale them, and the members follow | `members` |
| `scaling.enabled` | Members follow the StatefulSet's replicas | `true` |
| `port` | The port nodes talk on | `7000` |
| `storage.size`, `storage.storageClass` | Each node's volume | `1Gi`, the cluster's default |
| `resources`, `extraEnv`, `nodeSelector`, `tolerations`, `affinity` | As for any pod | none |

`members` names the cluster, as `CLUSTERIO_PEERS` does: keep it for the
cluster's life. A node refuses another whose peers differ, so changing it
on a running cluster stops its nodes from talking to each other.

## Scaling

Scale the StatefulSet, with `--set replicas=5` or `kubectl scale`, and the
members follow:

```sh
kubectl scale statefulset shop-clusterio --replicas=5
```

A pod past the first members starts as a node that
[joins](configuration.md#adding-members). The leader reads the
StatefulSet's replicas every few seconds and adds each new pod that is up,
one at a time; it gets the data from the leader. A pod scaled away
[removes itself](configuration.md#removing-members) from the members as it
stops, and marks its volume: if the StatefulSet grows again, the pod starts
from new data and joins again. A pod that restarts, or moves, keeps its
data and its place. The leader also removes a pod scaled away that died
before it could leave.

A cluster changes one member at a time, and each change needs a majority:
scale down by fewer than half the pods at once, so a majority stays up
while each pod leaves. Scaling below `members` works as any scale-down, but
a pod scaled away from among the first members joins again, from new data,
when it comes back.

The pods read their StatefulSet, and only that, through the Kubernetes API,
with a service account, a Role and a RoleBinding the chart makes. With
`scaling.enabled=false` the chart makes none, and the pods are the first
members, `replicas` equal to `members`.

Traffic between nodes is neither authenticated nor encrypted: keep it
inside the cluster's network.
