# dcgm-mps-operator
A Kubernetes operator that schedules GPU-sharing pods (NVIDIA MPS) using live GPU metrics from the DCGM exporter. Built with kubebuilder as part of a master's degree project.

## Description

When several pods share one GPU through NVIDIA MPS, the default Kubernetes scheduler only sees a count of GPU slices; it does not know how busy each GPU actually is. This operator adds a metrics-aware placement layer on top: it reads real GPU utilization from DCGM and uses it to decide where a new pod should go, when a node is overloaded, and when waiting pods can be let back in.

The operator only acts on pods labelled `mps-share: "true"`. All other pods are left untouched.

### How it works

**1. Placement (mutating webhook)** — `internal/webhook/v1/`

Every labelled pod is intercepted at creation time. Each GPU node gets a score:

```
score = 0.3 × (1 − GPU util) + 0.3 × (1 − memory util) + 0.4 × (4 / (MPS pods on node + 4))
```

- If the best score is at least `0.3`, the pod is pinned to that node (`kubernetes.io/hostname` node selector) and given `hostIPC` and root, which MPS clients need.
- Otherwise, or if the admission rate limit is full, the pod gets the node selector `no-capacity: "true"` so it stays Pending.

**2. Node state machine (controller)** — `internal/controller/`

Each GPU node is tracked in one of three modes:

| Mode | Entered when | Action |
|------|--------------|--------|
| `schedule` | default | normal placement |
| `scaledown` | GPU at 100%, XID 31 error, a failed MPS pod on the node, and score below cutoff | the newest 10% of running MPS pods are deleted and recreated as `<name>-resched`; the webhook stops placing pods on the node |
| `recovery` | GPU no longer saturated and a `no-capacity` pod has been Pending for over 2 minutes | the oldest Pending pod is recreated as `<name>-recovery` without the `no-capacity` selector, one at a time |

**3. Metrics collection** — `pkg/metrics/`

Finds the `nvidia-dcgm-exporter` pod on each node and scrapes `:9400/metrics` for `DCGM_FI_DEV_GPU_UTIL`, `DCGM_FI_DEV_MEM_COPY_UTIL` and `DCGM_FI_DEV_XID_ERRORS`.

**4. Admission rate limit** — `internal/window/`

A shared rolling window (10 seconds, 5 admissions per GPU node) keeps a burst of new pods from landing on a node before its metrics have caught up.

### Repository layout

| Path | Contents |
|------|----------|
| `cmd/main.go` | manager entry point; wires up the controller and webhook |
| `internal/webhook/v1/` | pod mutating webhook (scoring and placement) |
| `internal/controller/` | pod reconciler and per-node state machine |
| `internal/window/` | admission rate limiter |
| `pkg/metrics/` | DCGM exporter scraper |
| `pkg/common/` | list of nodes to exclude from scheduling |
| `config/` | kustomize manifests (CRD, RBAC, webhook, manager) |
| `nos/` | Nebuly OS (NOS) device plugin MPS config and Helm values |

### Requirements on the cluster

- NVIDIA GPU Operator with the DCGM exporter running on every GPU node
- MPS enabled on every GPU node through Nebuly OS (NOS), with no per-pod GPU limits (see `nos/`)
- cert-manager, for the webhook's TLS certificate

### Example workload

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: mps-demo
  labels:
    mps-share: "true"
spec:
  containers:
  - name: app
    image: nvidia/cuda:12.4.0-base-ubuntu22.04
    command: ["sleep", "infinity"]
```

The pod does not declare a GPU slice or memory limit. MPS is deployed without per-pod limits, and the operator controls sharing afterwards through placement, scale-down and recovery.

## Getting Started

### Prerequisites
- go version v1.22.0+
- docker version 17.03+.
- kubectl version v1.11.3+.
- Access to a Kubernetes v1.11.3+ cluster.

### To Deploy on the cluster
**Build and push your image to the location specified by `IMG`:**

```sh
make docker-build docker-push IMG=<some-registry>/dcgm-mps-operator:tag
```

**NOTE:** This image ought to be published in the personal registry you specified.
And it is required to have access to pull the image from the working environment.
Make sure you have the proper permission to the registry if the above commands don’t work.

**Install the CRDs into the cluster:**

```sh
make install
```

**Deploy the Manager to the cluster with the image specified by `IMG`:**

```sh
make deploy IMG=<some-registry>/dcgm-mps-operator:tag
```

> **NOTE**: If you encounter RBAC errors, you may need to grant yourself cluster-admin
privileges or be logged in as admin.

**Create instances of your solution**
You can apply the samples (examples) from the config/sample:

```sh
kubectl apply -k config/samples/
```

>**NOTE**: Ensure that the samples has default values to test it out.

### To Uninstall
**Delete the instances (CRs) from the cluster:**

```sh
kubectl delete -k config/samples/
```

**Delete the APIs(CRDs) from the cluster:**

```sh
make uninstall
```

**UnDeploy the controller from the cluster:**

```sh
make undeploy
```

## Project Distribution

Following are the steps to build the installer and distribute this project to users.

1. Build the installer for the image built and published in the registry:

```sh
make build-installer IMG=<some-registry>/dcgm-mps-operator:tag
```

NOTE: The makefile target mentioned above generates an 'install.yaml'
file in the dist directory. This file contains all the resources built
with Kustomize, which are necessary to install this project without
its dependencies.

2. Using the installer

Users can just run kubectl apply -f <URL for YAML BUNDLE> to install the project, i.e.:

```sh
kubectl apply -f https://raw.githubusercontent.com/<org>/dcgm-mps-operator/<tag or branch>/dist/install.yaml
```

## Contributing
// TODO(user): Add detailed information on how you would like others to contribute to this project

**NOTE:** Run `make help` for more information on all potential `make` targets

More information can be found via the [Kubebuilder Documentation](https://book.kubebuilder.io/introduction.html)

## License

Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.

