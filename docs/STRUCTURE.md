# Backbeat (P5): application structure record

Applies `Ideas/Docs/App_Structure_Standard.md` to programme P5. The archetype is **B (developer
platform with a console) + D (the libraries are the core)**. Every Build or Adapt row points at code
in this repo; every N/A row says why it is absent.

**Auth decision (one approach, standard §5.3 and §7).** Backbeat is a single-operator
infrastructure service, like a self-hosted queue. It has no end users, so there are no people
accounts. One bearer token (`BACKBEAT_TOKEN`) protects every `/v1` route and the console asks
for it. Multi-tenant keys, scopes and quotas belong to P6 (10 Credence for identity, 14 Portico
for the gateway), which will sit in front of this service. That is why most identity rows are
N/A rather than Adapt.

| Section | Status | Notes or reason |
|---|---|---|
| 1 Landing | Build | `apps/web/index.html`, built by Vite and served at `/` by the API. Built with the design-taste-frontend skill (deal recorded in the page comment). It covers the problem, the three modules, features tied to code, measured numbers from the README, drill results, a primary CTA (open the console) and a secondary CTA (read the drill results). No logos, testimonials or user counts. |
| 2 Explore | Adapt | The console (`/console`) with demo data from `npm run demo`. Seeing it requires a running local instance; there is no hosted demo. |
| 2 Pricing | N/A | Free, self-hosted portfolio project. Nothing is sold and no tier would be honest. |
| 2 About | Adapt | The landing footer and README "Status and limits": who built it, why, and that it is a portfolio project that is not production-hardened. |
| 2 Contact | Adapt | The repository's issues. A contact form would add spam surface for no benefit. There is no public remote yet. |
| 2 Documentation | Build | `README.md` (quick start, concepts, measured numbers, drill results, known limits), `docs/BLUEPRINT.md` (requirements, invariants, design), `docs/api.md` (HTTP reference and webhook contract), and a README per package. |
| 3 Sign up / Log in | Adapt | No accounts. The console's token prompt stores the operator token in `sessionStorage`. A wrong token gets a generic 401. |
| 4 Email verification | N/A | No email is collected. |
| 4 OTP | N/A | There is one operator credential and no second factor; P6 will add real identity. |
| 4 OAuth | N/A | No third-party identity is needed for a single operator token. |
| 4 Password recovery | N/A | No passwords. The token is set by whoever runs the server. |
| 5 Onboarding | Adapt | This is the "first API call guide": the README quick start (curl to enqueue a job, register an endpoint, start a workflow) and `npm run demo`, which seeds queues, a schedule, a demo receiver endpoint and workflow runs so every console screen has data. |
| 6 Main workspace | Build | The console (`apps/web/src`): overview, queues (pause and resume), jobs (filter, detail with attempts, cancel, requeue), dead letters (requeue), webhooks (endpoints, deliveries, attempts, replay) and workflow runs (step graph, retry). Every screen has loading, empty and error states. |
| 7 Dashboard | Build | The console overview: counts by state per queue, the oldest waiting job's age, dead letters, failing deliveries and running workflows, with links to act on them. |
| 7 Explore / Discover | N/A | There is nothing to browse beyond the operator's own queues; filters on the jobs and deliveries lists cover search. |
| 7 Products / Services | N/A | Not a catalogue product. |
| 7 Projects / Workspace | Adapt | The core objects are queues, endpoints and workflow definitions, managed through the API and console. There is no per-user permission model (single operator). |
| 7 Analytics / Reports | Adapt (benchmarks) | `/v1/stats` (counts, lag, throughput over the last minute), and `bench/` with `bench/results/` holding measured numbers and their setup (README "Performance"). |
| 7 Notifications | Adapt | Webhooks are the notification product (Knock). The console flags dead letters and failing deliveries. There are no in-app alerts or email. |
| 7 Messages / Inbox | N/A | Operators do not message each other here. |
| 7 User profile | N/A | No people accounts. |
| 8 Settings | Adapt | Per-queue settings (pause, visibility timeout, attempts, backoff) via the API. Server settings are environment variables, listed in the README. |
| 8 Billing | N/A | Nothing is charged. |
| 8 Subscription | N/A | As above. |
| 8 Security settings | Adapt | Token via env var with constant-time compare. Webhook secrets are 32 random bytes per endpoint and shown once at creation (stored in plaintext because signing needs them; see limits). There is no session list because there are no sessions. |
| 8 Help and support | Adapt | README "Known limits" and "Runbook", and issues. |
| 9 Logout | Adapt | "Forget token" in the console clears `sessionStorage`. There is no server session to end. |
| 9 Deactivation | N/A | No accounts. Endpoints can be disabled and queues paused, which is the operator's equivalent. |
| 9 Deletion | N/A | No accounts or personal data. Job and delivery retention is handled by `prune` (README "Data lifecycle"). |

## Archetype D routes

| Route | Status |
|---|---|
| `/` | Landing (Build) |
| `/docs` | Adapt: `README.md` and `docs/*.md` in the repository |
| `/playground` | Adapt: `/console` with `npm run demo` data |
| `/benchmarks` | Adapt: README "Performance" and `bench/results/` |
| `/about` | Adapt: landing footer and README |

## Quality gates (standard §8) as they apply

- **Unauthorised access is blocked:** `apps/platform/test/api.test.ts` checks for a 401 without the token or with a wrong one.
- **Signature checks:** `packages/knock/test/signature.test.ts` covers forged, tampered, stale, future-dated and malformed requests.
- **Secrets:** stored only in env (`BACKBEAT_TOKEN`, `DATABASE_URL`). Logs redact `authorization`. Endpoint secrets are returned only at creation.
- **Honesty:** the landing page and README state "portfolio project, not production-hardened", and every number links to the benchmark setup.
