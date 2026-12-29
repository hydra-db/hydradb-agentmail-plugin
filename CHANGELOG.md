# Changelog

## Unreleased

- Inbox and message ids are encoded in AgentMail URLs. Before, a message id
  with `/`, `?` or `#` gave a 404 and stopped the sync.

## 0.2.1

- Accepts `@hydradb/sdk` 2.1.11 and later 2.x versions. 0.2.0 started only with
  2.1.8, which still works. 2.1.9 is refused, because it drops the
  `app_knowledge` ingest field. The install command now names 2.1.11.
- Sends the plugin name and version in the `X-HydraDB-Client` header.

## 0.2.0

Breaking changes: the Python module is now `hydradb_agentmail`, and HydraDB
ingest now needs Node.js 22 and the HydraDB TypeScript SDK.

- HydraDB ingest goes through the HydraDB TypeScript SDK (`@hydradb/sdk` 2.1.8),
  like the CrewAI, LangChain and Hermes plugins. Install Node.js 22 or later and
  run `npm install --prefix "$HOME/.hydradb/python-plugins" --save-exact @hydradb/sdk@2.1.8`
  once. `ingest_items` no longer takes a `session` argument. Errors raise
  `HydraDBError` (with `status`, `retry_after` and `transient`) instead of
  `requests.HTTPError`.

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
- Each HydraDB request sends `X-HydraDB-Client: hydradb-agentmail-plugin/<version>`,
  so HydraDB counts it as plugin traffic.

## 0.1.0

- First release.
