---
layout: home
title: Promin
hero:
  name: Promin
  text: Durable AI agents and workflows, self-hosted
  tagline: Journaled agent turns, human approvals, evals with promotion gates, workers, scheduling and the Zorya control plane. TypeScript, MIT licensed, built on Perfect.
  actions:
    - theme: brand
      text: Get started
      link: /docs/getting-started/
    - theme: alt
      text: Concepts
      link: /docs/getting-started/concepts
    - theme: alt
      text: GitHub
      link: https://github.com/spilne/promin
features:
  - title: Durable agents
    details: Each turn is a workflow run. Finished model and tool calls replay from the journal instead of running again; approvals suspend durably.
    link: /docs/agent/quickstart
  - title: Evals and promotion gates
    details: Datasets, scorers, LLM judges, run history and live scoring, with gates that keep an agent version from going live until it passes.
    link: /docs/agent/evals
  - title: Zorya control plane
    details: One self-hosted server for agents, threads, approvals, workflows, schedules, workers and evals, with a dashboard and an HTTP API.
    link: /docs/agent/zorya
  - title: Durable workflows
    details: Typed DAGs, checkpoints, retries, signals and compensation, with pluggable storage.
    link: /docs/workflow/overview
  - title: Distributed execution
    details: Workers, at-least-once scheduling, fenced leases and concurrency controls across Postgres, Redis and SQLite.
    link: /docs/workflow/distributed-workers
  - title: Data pipelines
    details: DataFrames, SQL models, profiling and data quality checks in TypeScript.
    link: /docs/data/dataframe
---
