# ADR 1: Micro-batches instead of Real-Time Mode

Status: accepted, December 2026

## Context

Real-Time Mode would give sub-second latency, which sounds perfect for payments. But Free Edition only has
serverless compute, and there it runs only inside a continuous Lakeflow pipeline. It reads from Kafka-compatible
brokers or Kinesis, and it [doesn't support Delta](https://docs.databricks.com/aws/en/ldp/real-time) as a source
or a sink.

I read files from a Unity Catalog volume and write Delta tables, so that rules it out. Bringing in an external
Kafka isn't safe to rely on either, because Free Edition
[limits outbound internet access](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) to
a list of trusted domains.

## Decision

Normal micro-batch streaming in a Lakeflow pipeline. I measure the latency instead of guessing it.

## Consequences

- Latency will be seconds, not milliseconds. The measured number goes into the docs.
- The feature code doesn't know where payments come from, so a Kafka source can be added on a paid workspace.
