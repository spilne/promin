# @promin/zorya-host

The production reference host for Zorya. This private workspace package builds
the non-root OCI image, runs workflow and security migrations, configures the
Postgres-backed services, and exports traces, metrics, and structured logs.

The same image contains the optional sandbox-runner binary. The Helm chart
deploys that binary under a separate, narrowly scoped service account; the
Zorya API service account cannot create or delete sandbox resources.

See the [deployment chart](../../deploy/helm/zorya/README.md) and the
[execution isolation decision](../../documentation/docs/operations/execution-isolation.md).
