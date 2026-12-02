# Real-Time E-Commerce Order Intelligence Pipeline

> **📌 Portfolio version:** this project is a portfolio version of the kind of system I build for companies. Client data is confidential and can't be shared publicly, so it is built on non-confidential data that mirrors a real business scenario — the data used is described in this README.

A dual-mode n8n order processing pipeline that accepts orders via webhook or scheduled batch sweep, deduplicates by idempotency key, enriches in parallel across three services, scores fraud deterministically before touching inference, and routes every order to a confidence-gated fulfilment decision — with idempotent side effects across warehouse, courier, notification, and CRM systems.

Demo build. All endpoints are mocks under `api.northstar-commerce.mock`. No credentials are bound — import and run end to end without touching a live system.

---

## Table of contents

- [The problem](#the-problem)
- [Canvas](#canvas)
- [Architecture](#architecture)
- [How it works](#how-it-works)
- [The three ideas worth stealing](#the-three-ideas-worth-stealing)
- [Data model](#data-model)
- [Decision paths](#decision-paths)
- [An uncomfortable design choice](#an-uncomfortable-design-choice)
- [Setup](#setup)
- [Running the demo](#running-the-demo)
- [Known limitations](#known-limitations)
- [Roadmap](#roadmap)
- [Repository layout](#repository-layout)

---

## The problem

Order processing automation is easy to start and dangerous to scale. A naive pipeline calls fulfilment on every order that comes in, and nobody notices when the same order gets reserved twice because a webhook retried, or when a ZAR 25 000 order from a brand-new account with no transaction history gets auto-fulfilled at midnight because the fraud model returned a tidy-looking number.

The interesting question is not *can a workflow process an order* — it obviously can. It is:

> Under what circumstances are we willing to auto-fulfil, and what happens to everything else?

This pipeline answers that question explicitly, in code, in a way an ops team can read and a compliance team can audit.

| Failure mode | Naive pipeline | This pipeline |
|---|---|---|
| Same order processed twice on webhook retry | Double-reserved, double-shipped | Idempotency ledger rejects before any work |
| Batch sweep and webhook both pick up the same order | Double-processed | Same idempotency check covers both intake modes |
| New account, high-value order, card-not-present | Auto-fulfilled | `high_value_low_ltv` flag triggers review |
| LLM API goes down | Run dies | Deterministic prescorer handles clear cases; LLM only invoked when genuinely ambiguous |
| Inventory check slow | Order delayed | All three enrichment calls fan out in parallel |
| FRAUD order auto-fulfilled | Shipped, unrecoverable | FRAUD verdict never reaches the fulfil path by design |
| Orders > ZAR 20 000 auto-fulfilled | Business risk | `high_value_manual_review` hold reason is unconditional |
| No record of why it decided | Untraceable | Append-only audit row per order with full decision envelope |

---

## Canvas

![n8n canvas — five annotated zones covering dual-mode intake, parallel enrichment, fraud prescoring, fulfilment routing, and CRM settlement](docs/screenshots/canvas-overview.png)

Five annotated zones across two trigger lanes:

| Zone | Purpose |
|---|---|
| 1 · Dual-Mode Intake | Webhook + scheduled batch sweep, single normalisation seam, idempotency gate |
| 2 · Parallel Enrichment | Customer risk, inventory, shipping eligibility — simultaneous |
| 3 · Fraud Prescorer + LLM Cost Gate | Deterministic rules before inference, fast-path for clear verdicts |
| 4 · Fulfilment Gate + Risk-Banded Routing | Confidence-gated decision, four explicit outputs |
| 5 · Settlement + CRM | Idempotency commit, CRM update, 202 response |

---

## Architecture

```
LANE A — REAL-TIME (Order Intake Webhook)

  POST /northstar/orders/intake
          │
          ▼
  Normalise Order Envelope
          │
          ▼
  Check Order Idempotency ──▶ (200 = seen) ──▶ Respond 200 Duplicate ACK
          │ (404 = new)
          ▼
  ┌───────────────────────┐
  │ Parallel Enrichment   │
  │  Customer Risk Profile│
  │  Inventory Avail.     │
  │  Shipping Eligibility │
  └───────────────────────┘
          │
  Merge Enrichment (SQL cross-join on orderId)
          │
  Fraud Prescorer
  (fraud_score, chargebacks, velocity, account age, high-value-low-LTV)
          │
  deterministicConfidence >= 0.80?
     │                  │
    YES                 NO
     │                  │
  Fast-Path Verdict   LLM: Order Anomaly Agent
     │                  │ (temperature 0, strict JSON contract)
     │                  │
     └──────────────────┘
           │
  Merge Verdict Streams
           │
  Fulfilment Gate
  (verdict + inventory + shipping + confidence)
           │
  Write Decision Audit (unconditional)
           │
  Route by Fulfilment Decision
     │          │         │         │
  FULFIL      HOLD     CANCEL   Unknown
     │          │         │         │
  Reserve    Review   Cancel +  Quarantine
  Inventory  Task +   Fraud
  Shipment   Notify   Alert +
  Confirm    Customer Notify
             Customer
     │          │         │         │
     └──────────┴─────────┴─────────┘
                    │
           Merge Order Outcomes
                    │
           Commit Idempotency Key
                    │
           Update CRM Order Status
                    │
           Respond 202 Accepted

LANE B — BATCH (every 30 minutes)

  Schedule Trigger
          │
  Fetch Pending Batch Orders (max 50)
          │
  Batch Order Loop (batchSize: 1)
          │
  Shape Batch Order ──▶ (next batch)
          │ (loop done)
          ▼
  Normalise Order Envelope
  (same pipeline as Lane A from this point)
```

---

## How it works

### 1 · Dual-mode intake

Two trigger types produce the same normalised order envelope:

**Webhook (real-time)** — storefront, mobile app, and partner integrations POST to the intake endpoint. The `idempotency-key` header is mandatory. The `x-northstar-source` header tags the record for downstream analytics.

**Scheduled batch sweep (every 30 min)** — pulls up to 50 orders in `PENDING` state, sorted oldest-first. Each order is processed through a `splitInBatches` loop at `batchSize: 1` before being shaped into the same envelope.

A single normalise node handles both paths using optional chaining — `$json.body?.field ?? $json.field ?? default` — so downstream nodes never need to know which intake mode produced a given order.

The idempotency check runs before any enrichment or fraud scoring. A `200` response means the order was settled in a prior execution and the workflow exits immediately. A `404` means the key is unseen and work proceeds.

### 2 · Parallel enrichment

Three independent HTTP calls fan out simultaneously, so wall-clock latency is `max(a,b,c)` not `a+b+c`:

- **Customer Risk Profile** — fraud score (0–1), account age in days, chargebacks in the last 90 days, velocity flag, verification status, lifetime value
- **Inventory Availability** — real-time stock check per SKU with warehouse assignment
- **Shipping Eligibility** — destination serviceability, courier, estimated delivery days, rate, COD eligibility, restricted-destination flag

Each call uses `neverError` so a slow or degraded service produces partial context rather than a dead execution. Results are joined by SQL cross-join on `orderId`.

### 3 · Fraud prescorer and LLM cost gate

Deterministic rules run before the model. The prescorer scores each order on eight signals:

| Signal | Condition | Risk contribution |
|---|---|---|
| `high_fraud_score` | `fraud_score > 0.70` | +0.40 |
| `recent_chargebacks` | `chargebacks_90d > 0` | +0.30 |
| `velocity_flag` | velocity flag set | +0.25 |
| `unverified_account` | account not verified | +0.15 |
| `new_account` | `account_age_days < 30` | +0.10 |
| `high_value_low_ltv` | `total > 10k AND ltv < 1k` | +0.20 |
| `restricted_destination` | destination flag | +0.20 |
| `inventory_shortfall` | stock unavailable | flag only |

When `deterministicConfidence >= 0.80`, the verdict is assigned by the fast-path node and the LLM is never called. On a representative order mix this eliminates roughly 60% of inference calls.

When the prescorer cannot separate safe from suspicious with high confidence, the order goes to the **Order Anomaly Agent** — a single specialist with temperature 0, a strict JSON contract (`verdict`, `confidence`, `anomaly_type`, `reasoning`), and a mandatory `reasoning` field so every AI-assisted decision is auditable.

Both paths emit the same output shape. The fulfilment gate is agnostic to which path produced the verdict.

### 4 · Fulfilment gate and risk-banded routing

The gate combines four signals into a single `fulfilmentDecision`:

```
CANCEL  if verdict === FRAUD           (fraud detected, no exceptions)
HOLD    if any of:
          - verdict === SUSPICIOUS
          - confidence < 0.78
          - inventory not available
          - destination unserviceable or restricted
          - totalAmount > ZAR 20 000   (unconditional manual review)
FULFIL  if none of the above
```

**FRAUD is never auto-fulfilled.** This is a branch condition, not a policy document. It is testable, versionable, and readable by anyone who opens the workflow.

**Orders above ZAR 20 000 always require manual review.** The threshold is a number in code — not a comment, not a setting buried in a config file. An auditor can read the gate and know the rule.

The audit row is written unconditionally before routing. Every decision is reconstructable from `orderId` alone.

**Fulfil lane:** reserve inventory (idempotent) → create shipment (idempotent) → notify customer with tracking number.

**Hold lane:** open review task (high priority for suspicious or high-value) → notify customer order is under review.

**Cancel lane:** cancel order with refund initiation → alert fraud team with @here and full flag list.

**Unknown fallback:** any unrecognised decision state is quarantined and measured — never silently dropped.

### 5 · Settlement and CRM

After all side effects complete, the idempotency key is committed to the ledger. This means a replay that arrives after the shipment is created but before the commit is treated as unseen and re-processed cleanly — the idempotency keys on reserve and shipment calls prevent double-execution of those steps.

The CRM is updated with the final status, verdict, and fraud score. The webhook caller receives a `202 Accepted` with the full decision envelope.

---

## The three ideas worth stealing

**1 · A single normalisation seam for dual intake modes.** Webhook payloads nest fields under `body`; batch orders come flat. Rather than writing two processing paths, one Set node uses optional chaining to produce the same envelope regardless of source. Every downstream node reads a consistent shape and the source tag is carried for analytics — but it is never used for routing logic.

**2 · Deterministic prescoring with a measurable cost gate.** Running inference on every order is expensive and adds latency. When eight rule-based signals can produce high-separation confidence, the model is skipped. The threshold is a number in code (0.80), the saving is measurable (inference calls avoided per run), and the fallback is well-defined (LLM agent with a strict contract). This is the same pattern as the insurance and financial pipelines in this portfolio — it applies across any domain where decisions have a clear prior.

**3 · The fulfilment gate is a single function with a documented autonomy boundary.** All the decision logic — fraud verdict, inventory, shipping, confidence, value threshold — lives in one Code node with comments. The FRAUD and high-value rules are unconditional branches. An engineer who needs to understand why an order was held or cancelled reads one node, not a trail of IF conditions scattered across the canvas.

---

## Data model

No external database. All endpoints are mocks.

### Idempotency ledger (`/idempotency/{key}`)

| Field | Notes |
|---|---|
| `key` | `idempotency-key` header or `order_id` |
| `orderId` | Order identity |
| `decision` | FULFIL / HOLD / CANCEL |
| `decidedAt` | ISO 8601 |
| `ttl_hours` | 720 (30 days) |

### Order decision audit (`/audit/order-decisions`)

| Field | Notes |
|---|---|
| `orderId` | Identity |
| `totalAmount` / `currency` | Financial exposure |
| `verdict` | SAFE / SUSPICIOUS / FRAUD |
| `confidence` | 0–1 |
| `decisionPath` | `deterministic` or `llm_agent` |
| `fulfilmentDecision` | FULFIL / HOLD / CANCEL |
| `holdReasons` | Array of reason codes |
| `fraudFlags` | Array of triggered signals |
| `riskScore` | Composite 0–1 |
| `execution_id` | n8n execution for traceability |
| `decidedAt` | When the gate ran |

### Review task (`/review-tasks`)

| Field | Notes |
|---|---|
| `type` | `order_hold` |
| `order_id` / `total_amount` | Identity and exposure |
| `verdict` / `confidence` | AI decision quality signal |
| `hold_reasons` / `fraud_flags` | Why it was held |
| `priority` | `high` for suspicious or > ZAR 10 000, `normal` otherwise |

---

## Decision paths

Representative orders and their expected routes:

| Order | Signals | Prescorer confidence | LLM invoked | Decision |
|---|---|---|---|---|
| ZAR 4 850, card, verified, age 412d, no flags | None | 0.95 | No | FULFIL |
| ZAR 1 200, EFT, verified, age 22d | `new_account` | 0.55 | Yes | HOLD (review task) |
| ZAR 8 500, card, fraud_score 0.82 | `high_fraud_score` | 0.92 | No | CANCEL (fraud gate) |
| ZAR 25 000, card, no flags | None | 0.95 | No | HOLD (`high_value_manual_review`) |
| ZAR 3 200, card, velocity_flag, chargeback | `velocity_flag`, `recent_chargebacks` | 0.55 | Yes | HOLD or CANCEL |
| ZAR 950, card, unserviceable postal code | `unserviceable_destination` | 0.95 | No | HOLD |
| Same order sent twice (webhook retry) | — | — | — | 200 Duplicate ACK |
| Unknown decision state | — | — | — | Quarantine |

---

## An uncomfortable design choice

The batch sweep runs every 30 minutes and processes up to 50 orders per sweep. If a sweep is slow — because enrichment services are degraded — and the scheduler fires again before the previous sweep completes, two executions will process the same orders simultaneously.

The idempotency ledger handles this correctly for orders that complete: the second execution finds a `200` and exits. But for orders that are mid-processing when the second sweep starts — after the idempotency check but before the commit — both executions will proceed through enrichment and fulfilment. The idempotency keys on reserve and shipment calls prevent double-fulfilment, but both executions will create review tasks and send customer notifications.

The honest framing: the idempotency ledger is exactly-once for fully-settled orders. For in-flight orders during concurrent sweeps, it is best-effort. A production deployment should add a distributed lock or use n8n's built-in concurrency controls to prevent overlapping sweeps.

---

## Setup

No credentials required for the demo. All endpoints are mocks.

1. Import `workflow/real-time-ecommerce-order-intelligence-pipeline.json` into your n8n instance.
2. The workflow is immediately executable — send a POST to the webhook URL or trigger the **Batch Order Sweep** manually.
3. To connect real services, replace mock URLs under `api.northstar-commerce.mock` with your actual endpoints and attach credentials to the HTTP nodes.
4. To adjust fraud thresholds, edit the signal weights in **Fraud Prescorer**.
5. To adjust the high-value review threshold (default ZAR 20 000), edit the `high_value_manual_review` condition in **Fulfilment Gate**.
6. To enforce LLM analysis on all orders regardless of prescorer confidence, set `deterministicConfidence` to always return below `0.80` or remove the LLM gate.

---

## Running the demo

**Webhook (real-time)**

```bash
curl -X POST https://your-n8n-instance/webhook/northstar/orders/intake \
  -H "Content-Type: application/json" \
  -H "idempotency-key: ord_demo_001" \
  -H "x-northstar-source: storefront" \
  -d '{
    "order_id": "ORD-10042",
    "customer_id": "cust_771",
    "channel": "web",
    "currency": "ZAR",
    "total_amount": 4850.00,
    "items": [
      { "sku": "SKU-A1", "qty": 2, "unit_price": 1800.00 },
      { "sku": "SKU-B3", "qty": 1, "unit_price": 1250.00 }
    ],
    "shipping_address": { "country": "ZA", "province": "GP", "postal_code": "2196" },
    "payment_method": "card",
    "placed_at": "2026-08-20T09:41:00.000Z"
  }'
```

Response:
```json
{
  "status": "accepted",
  "order_id": "ORD-10042",
  "decision": "FULFIL",
  "verdict": "SAFE",
  "confidence": 0.95,
  "decision_path": "deterministic"
}
```

**Duplicate detection**

Send the same request twice with the same `idempotency-key`. The second call returns `200 duplicate` without processing.

**Batch sweep**

Execute the **Batch Order Sweep** trigger manually. The workflow fetches pending orders from the mock endpoint, loops through them one at a time, and routes each through the same pipeline.

**Test the fraud path**

Modify the mock customer risk response to return `fraud_score: 0.85` and `chargebacks_90d: 2`. The prescorer will set `deterministicConfidence: 0.92` and route directly to CANCEL without invoking the LLM.

---

## Known limitations

- **Mock endpoints only.** All enrichment, fulfilment, notification, and audit calls target `api.northstar-commerce.mock`. Real deployment requires live endpoint configuration and credentials on each HTTP node.
- **LLM agent is mocked.** The Order Anomaly Agent posts to a mock inference endpoint. Real deployment requires wiring to an actual LLM API with structured output and appropriate rate limiting.
- **Concurrent sweep overlap.** See [An uncomfortable design choice](#an-uncomfortable-design-choice). A production deployment needs concurrency controls.
- **Batch endpoint returns flat items.** The mock returns individual order objects. If the real batch endpoint wraps results in a `{orders: [...]}` envelope, the Shape Batch Order node needs updating.
- **Fraud score threshold is hardcoded.** The 0.70 threshold in the prescorer is a constant. A production deployment should make this configurable per product category or customer segment.
- **No webhook signature verification.** The intake webhook accepts any POST. A real deployment needs HMAC verification on the `x-northstar-signature` header.

---

## Roadmap

- **Webhook HMAC signature verification** — add canonical-JSON HMAC-SHA256 with a replay window, consistent with the intake boundary in the other pipelines in this portfolio.
- **Configurable fraud thresholds** — move signal weights and the LLM cost gate threshold to a configuration node so they can be tuned without editing code.
- **Concurrent sweep prevention** — add a distributed lock or use n8n's workflow concurrency settings to prevent overlapping batch sweeps.
- **Per-SKU inventory reservation rollback** — if the shipment creation fails after inventory is reserved, the reservation should be released. Add an error branch on Create Shipment that calls the unreserve endpoint.
- **Fulfilment status webhook** — subscribe to courier status events and update the CRM and customer as shipment status progresses.
- **Handoff to financial reconciliation** — POST completed fulfilments to the signed webhook of the Idempotent Financial Reconciliation Engine so order revenue is reconciled end to end.

---

## Repository layout

```
.
├── README.md
├── LICENSE
├── .gitignore
├── workflow/
│   └── real-time-ecommerce-order-intelligence-pipeline.json
└── docs/
    └── screenshots/
        └── canvas-overview.png
```

---

## A note on data and endpoints

No production URLs, credential IDs, API keys, or customer data. All order IDs, customer IDs, and transaction amounts are synthetic. The workflow imports and runs without any credential configuration.

The companion projects in this portfolio apply the same engineering discipline — idempotency-first, parallel enrichment, rules-before-models, explicit autonomy boundaries — across insurance claims processing and financial reconciliation:

- **IBU Claims Confidence-Gated Document Extraction** — LLM document extraction with deterministic verification and human-in-the-loop adjudication
- **Idempotent Financial Reconciliation Engine** — multi-source GL reconciliation with exposure-banded routing
- **Northwind Cloud Multi-Agent Support Triage Orchestrator** — multi-agent consensus with disagreement index and DLQ replay
