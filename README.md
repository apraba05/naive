# Agent Spend-Cap & Model-Routing Gateway

Model routing with fallbacks, spend-capped governance, policy enforcement, audit logging, Agent Infrastructure as Code.

**Live demo:** https://naive.ashanpraba.com

The demo runs entirely in the browser against seeded data — no API keys,
no accounts, and no external services required.

## Stack

- Go
- Redis
- AWS Bedrock
- Helm
- Kubernetes
- Terraform (or plain YAML manifest)
- CI/CD (GitHub Actions)

## How it works

- Write agent-policy.yaml with spend_cap_usd, primary_model, fallback_model, agent_id.
- Go service: middleware reads policy, checks/increments spend counter in Redis, rejects calls over cap with 402.
- Call Bedrock (or mocked latency/error injector) for primary model; on timeout/error, automatically retry against fallback model.
- Log every request (agent_id, model used, cost, latency, allow/deny) as structured JSON to stdout for audit trail.
- Packaged as a minimal Helm chart, deploy to local kind/k3d cluster, apply via kubectl/ArgoCD app manifest.
- Record: hit endpoint repeatedly until spend cap trips (blocked), then simulate primary model failure to show fallback routing, then tail audit log.

## Running locally

```bash
cd src
bash run.sh
```

Then open the printed URL. A prebuilt static version of the UI lives in
`src/web/` and can be opened directly with no server.
