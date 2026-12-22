# ADR 1: Stream in micro-batches, not Real-Time Mode

Status: accepted, December 2026

## Context

Real-Time Mode gives sub-second latency. On serverless compute, the only kind Free Edition has, it
runs only inside a continuous Lakeflow pipeline. Its sources are Kafka-compatible brokers and
Kinesis, and it [does not support Delta](https://docs.databricks.com/aws/en/ldp/real-time) as a
source or a sink.

This project reads files from a Unity Catalog volume and writes Delta tables. Free Edition also
[restricts outbound internet access](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
to a set of trusted domains, so an external Kafka broker cannot be relied on.

## Decision

Use micro-batch streaming in a Lakeflow pipeline, and measure the latency from payment to alert.

## Consequences

- Expect latency in seconds rather than milliseconds. The measured figure will be published.
- Feature logic stays separate from the source, so a Kafka source could be added on a paid
  workspace.
