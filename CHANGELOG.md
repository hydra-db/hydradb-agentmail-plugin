# Changelog

## 0.2.0

Breaking change: the Python module is now `hydradb_agentmail`.

- The package installed a top-level module named `agentmail`. That is the
  import name of the official AgentMail Python SDK, so with both installed,
  `agentmail-sync` failed with `ImportError: cannot import name 'main'` and
  `from agentmail import ...` loaded the SDK. The module is now
  `hydradb_agentmail`. The `agentmail-sync` command does not change.
  To migrate, change `from agentmail import ...` to
  `from hydradb_agentmail import ...`.
- Syncs every inbox. 0.1.0 read only the first page of inboxes (100).
- Sends `type=knowledge` on ingest (0.1.0 sent the old `kind` field).
- Retries HydraDB ingest on HTTP 429, HTTP 5xx and connection errors with
  backoff, and uses `Retry-After`. Before, one error stopped the sync.
  A `Retry-After` HTTP date no longer crashes the AgentMail reads.
- A message with no `message_id` gets a stable id. Before, the server made a
  new id on each sync, so each re-sync added a copy.
- Shortens long address and list fields so `additional_metadata` stays under
  HydraDB's 1024-byte limit. Before, one email with many recipients made the
  server reject its whole batch of 50.
- A Message-ID longer than 100 bytes (HydraDB's id limit) becomes a short
  stable id. Before, it made HydraDB reject its whole batch.
- Counts items that HydraDB reports as failed in the API v2 response.
- Sends batches while it reads the inboxes and logs progress to stderr.
- New environment variables: `HYDRADB_BASE_URL`, `AGENTMAIL_BASE_URL`.
- A missing required environment variable now gives a clear message.
- `python -m hydradb_agentmail` runs the sync.

## 0.1.0

- First release.
