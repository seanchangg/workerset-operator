# workerset-operator

A Kubernetes controller for coordinated startup, rendezvous, and gang-style failure recovery for distributed PyTorch workloads (`torch.distributed.init_process_group`).

## What It Does

* **Reconciliation Loop & State Machine:** Continuously reconciles worker pods against desired state, tracking explicit lifecycle transitions (`Starting -> Running` and `Running -> Broken`) alongside a mock VM abstraction to simulate finalizer behavior with 3rd party devices.
* **Gang Restart & Idempotent Accounting:** Treats the worker set as a single fault domain, so if any worker transitions to `Broken`, the controller tears down and restarts the full group. Restart counts are tracked without double-counting by distinguishing pods already in a `Terminating` state from newly failed (`Broken`) pods across reconciliation passes.
* **Peer Discovery via Headless Service:** Automatically provisions a Kubernetes Headless Service to give workers stable DNS identities for PyTorch rendezvous before creating any pods. Injects `MASTER_ADDR` (defaulting to `worker-0`) and `MASTER_PORT` (defaulting to `8080`) into worker pods so `init_process_group` can bootstrap without hardcoded pod IPs.

## State Lifecycle

1. **Bootstrap:** Controller creates the Headless Service and spawns worker pods with `MASTER_ADDR` (`worker-0`) and `MASTER_PORT` (`8080`) configured.
2. **Startup (`Starting -> Running`):** Workers resolve `worker-0` via Headless Service DNS and coordinate rendezvous.
3. **Fault Recovery (`Running -> Broken`):** On single-pod failure, the controller initiates a gang restart of all workers while filtering `Terminating` pods so the failure increments the total restart counter exactly once.
