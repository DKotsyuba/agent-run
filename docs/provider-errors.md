# Provider failures

Failed, timed-out and lost runs also carry `failure_source`: `provider`,
`run`, `harness` or `worker`. When the model provider caused the failure
(HTTP 429, 5xx, quota, expired login, context or content policy), the
completion notice, `answer` and `list_agents` add a `provider_failure` report:
class (`rate_limited`, `quota_exhausted`, `provider_server_error`,
`overloaded`, `auth_expired`, `logged_out`, `context_too_long`,
`content_rejected`, `network_timeout`, `unknown_provider_error`),
`transient`/`persistent`, HTTP status, provider code (for example z.ai
`1234`), failed attempts with their first/last time, and a recommended
action. Run itself is healthy in that case; follow the recommendation
instead of debugging Run. The classes come from the embedded provider error
map (`assets/provider_errors.json`).

When Claude Code reports the same provider server error
`core.provider_error_early_stop` times in a row (default 3, 0 disables),
Run stops the attempt with `failure_kind` `provider_error` instead of waiting
out the harness's retry loop. A resume replays the same native context: after
a `provider_server_error` or `context_too_long`, prefer a fresh start with a
summary of the work so far, or another provider.

## Evidence and map

The map is data: ordered rules match on provider id, provider error code,
HTTP status, harness-native error identifier, Run `failure_kind` and the
redacted failure text; the first match decides the class. Text-only rules
need an API marker (for example `API Error:`) unless marked standalone, so a
harness crash whose stderr mentions a timeout is not blamed on the provider.
Claude Code `system/api_retry` frames, API-error assistant frames and the
result's `api_error_status`, and Codex `error` notifications and failed turns
supply the status, native error, attempt count and time window. Each Claude
Code retry is journaled as a content-free `provider_api_retry` event; an
early stop adds `provider_early_stop`. The report is recorded once per failed
execution as the `provider_failure` event. It is diagnostic only: quota
failover and binding cooldowns still use the authoritative native signals.
