# Logging

## Process output {#process}

Capture stdout and stderr with service identity, pod, shard and timestamp. Startup and diagnostic messages are text. The [CLI](../reference/configuration.md) does not expose a general log-level switch. Retain the original messages and apply filtering only to the downstream view.

## Audit location and growth {#audit}

The [engine](https://github.com/future-agi/trajectdb/blob/main/src/engine.rs) defaults to `audit/siem_audit.jsonl` under its storage root. Set `--audit-log-path` for a dedicated persistent location when the storage root is temporary. Avoid sharing one output file across independent processes.

The [audit logger](https://github.com/future-agi/trajectdb/blob/main/src/security/enterprise.rs) links entries by hash and maintains chain state. Estimate growth from observed event frequency and encoded line lengths. Monitor free space, write errors, shipper offsets and gaps at the receiver.

## Shipping and rotation {#rotation}

Tail complete lines in byte order, retain original bytes and checkpoint the shipping offset independently. Archive immutable copies in a separate access domain. Redact only downstream copies used for analysis.

Avoid external truncation, rewriting or rotating a live audit chain. Before moving storage, stop writes, shut down the service and copy the full log and associated checkpoint state together. Verify continuity and the next appended event after reopening. Retain the previous copy until restore and chain validation have succeeded.

## Limits

Hash checks do not preserve a deleted log. Keep independent copies and protect verification material.

## Not supported

Generic copy-and-truncate rotation cannot guarantee a continuous audit chain.
