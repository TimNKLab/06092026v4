# 🚀 NKDash

NKDash is a **Business Intelligence + ETL platform** for New Khatulistiwa retail/FMCG. It pulls data
from **Odoo** via RPC, lands it as **Parquet** in a local data lake, and serves fast analytics through
a **Dash** dashboard queried with **DuckDB in-memory** — running as a single Docker container in
**Solo Mode** (Dash BI + Streamlit Admin + background Scheduler), with no external database.

## 📖 Documentation — one source of truth

> **All project documentation lives in [`SSOT.md`](SSOT.md).**
> README, architecture, knowledge graph, ETL reference, milestones, and the operations runbook are
> consolidated there. If anything elsewhere conflicts with `SSOT.md`, **`SSOT.md` wins.**

Jump to the relevant section of [`SSOT.md`](SSOT.md):
- [Quick Start](SSOT.md#2-quick-start) — clone, `.env`, `docker-compose up`
- [Codebase Ground Truth](SSOT.md#3-codebase-ground-truth-authoritative-current-state)
- [Architecture (Solo Mode)](SSOT.md#4-architecture-solo-mode)
- [ETL Reference](SSOT.md#6-etl-reference-sources-tasks-business-rules)
- [Operations Runbook](SSOT.md#10-operations-runbook)

## ⚡ TL;DR

```bash
git clone <repo-url> && cd nkdash
cp .env.example .env   # fill in Odoo credentials
mkdir -p data-lake
docker-compose up -d --build
```

| Service | URL |
|---|---|
| Dashboard (Dash BI) | http://localhost:8050 |
| Admin UI (Streamlit) | http://localhost:8501 |

Validate: `docker-compose exec nkdash python3 tests/phase4_production_validator.py`

## 🔗 Other references
- Operational runbook: `docs/runbook.md`
- Oracle Cloud deploy: `docs/ORACLE_CLOUD_DEPLOY.md`
- Troubleshooting catalog: `TROUBLESHOOTING.md`
- Historical / planning docs: `docs/archive/`
