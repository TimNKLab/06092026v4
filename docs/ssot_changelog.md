# NKDash SSOT Changelog

This document tracks changes to the SSOT (Single Source of Truth) documentation structure and content.

## Version 5.3 - 2026-06-09 (Reconciliation R3)
- **Dead Celery code removed:** deleted `etl_tasks.py` (hard-imports celery, not installed) and the
  `etl/pipelines/` package (daily/ranges/health — Celery-only), plus the GUI/ops runners
  `etl_runner.py`, `detl_runner.py`, `manage-etl.bat`, and the 21 `scripts/*` that imported `etl_tasks`.
- **Kept & migrated:** `scripts/build_vendor_company_aggregates.py` now uses the modular path
  (`etl.core.vendor_aggregator` + `etl.load.star_schema`) instead of the removed Celery task.
- **Tests:** removed `tests/test_profit_etl.py` (imported legacy private `_build_*` from `etl_tasks`;
  modular equivalents exist in `etl/core/profit_calculator.py`). `tests/test_structure.py` (modular
  `etl.tasks`) and the parity test (inline frozen baseline) are unaffected.
- **Cosmetic drift:** updated `etl/__init__.py` docstring (no more etl_tasks) and
  `tests/test_overview_page_thorough.py` docstring (Executive Overview = `pages/home.py`; no
  `pages/executive.py`).
- Runtime was already Celery-free (gunicorn/streamlit/scheduler), so no behavior change.

## Version 5.2 - 2026-06-09 (Reconciliation R2)
- **Daily pipeline completeness:** `scheduler/main.py::run_full_daily_pipeline` now delegates to
  `etl/core/full_sync.py::sync_one_day` (and `run_backfill_pipeline` → `run_full_range_sync`).
  Fixes the gap where the automated daily run skipped executive revenue
  (`fact_pos_orders`/`fact_sale_orders`/`agg_executive_revenue_daily`), vendor (PO facts +
  `agg_vendor_company_daily`), and inventory aggregates
  (`agg_inventory_daily`/`agg_inventory_snapshot_daily`) — previously only refreshed via the manual
  Streamlit full sync, leaving Executive Overview / Vendor Performance / Super-Inventory fast-path stale.
- Removed the duplicated inline daily pipeline and now-unused imports (`pl`, `STAR_SCHEMA_PATH`,
  `write_partitioned`, `etl.extract.{pos,invoices,inventory_moves,stock_quants}`).
- Added 4 guard tests (delegation + aggregate coverage) to `tests/test_reconciliation_2026_06_09.py`
  (suite now 9/9 pass).

## Version 5.1 - 2026-06-09 (Reconciliation R1)
- **Item 1 — ABC analysis:** verified the current value-based cumulative 80/95 method is correct
  (per standard inventory-management ABC references). No formula change; added an explanatory
  **formula tooltip** on the ABC page (`_abc_formula_tooltip()` in `pages/inventory.py`).
- **Item 2 — terminology:** renamed all user-facing labels "Days of Cover" / "DSI" / "Days Left" to
  **"Days of Sales"** in `pages/inventory.py` and `services/inventory_charts.py` (+ test title in
  `tests/test_chart_structures.py`). Internal field `days_of_cover` kept; mismatch documented in
  SSOT §3 (Terminology) and the knowledge graph (§8 C17/C23/C24).
- **Item 3 — sell-through receipts:** `units_received` now excludes inventory adjustments (counts only
  supplier + production inbound), keeping `units_adjustment_in` as a diagnostic; updated
  `services/inventory_metrics.py` and `admin/pages/7_inventory_diagnostics.py`.
- **Item 4 — cost extraction:** `etl/extract/dimensions.py` now pulls `standard_price` (used by both
  the scheduler and the Streamlit Full Odoo Range Sync), fixing the ~100% margin regression.
- New tests: `tests/test_reconciliation_2026_06_09.py` (5/5 pass).

## Version 5.0 - 2026-06-09 (Documentation Consolidation)
- **Consolidated all top-level docs into a single canonical `SSOT.md`.**
  - Merged `README.md`, `DOCUMENTATION.md`, and `MIGRATION/knowledge_graph.md` into `SSOT.md`.
  - `README.md` rewritten as a thin pointer/TL;DR that links into `SSOT.md` sections.
  - `DOCUMENTATION.md` and `MIGRATION/knowledge_graph.md` **removed** (content absorbed; history in git).
- Added pointer banners to supplementary docs so everything defers to `SSOT.md`:
  `ETL_GUIDE.md`, `docs/ARCHITECTURE.md`, `docs/DATA_LOGIC_GUIDE.md`, `MIGRATION/HANDOFF_SUMMARY.md`.
- Rewrote ETL/operations content to **Solo Mode** (removed obsolete Celery/Redis/Beat instructions
  that were still in the old `DOCUMENTATION.md`).
- `SSOT.md` new structure: §3 Codebase Ground Truth, §6 ETL Reference, §8 Knowledge Graph, §10 Runbook.

## Version 4.2 - 2026-06-09 (Codebase Reconciliation)
- Reconciled `SSOT.md` and `MIGRATION/knowledge_graph.md` against the actual cloned `main` codebase.
- Corrections where the **code was more current than the docs**:
  - Test suite has **152 active test functions** (the long-repeated "52/52" was an M12-era snapshot).
  - **No `pages/executive.py`** exists — the Executive/C-level Overview is implemented in `pages/home.py` (`path='/'`, title "Executive Overview"). Older masterplan/handoff references to a separate executive page are obsolete.
  - Documented previously-unlisted modules: `services/vendor_metrics.py` and `etl/core/executive_aggregator.py`, plus `etl/core/full_sync.py`.
  - Enumerated the full DuckDB view/table set actually registered by `services/duckdb_connector.py`.
  - Confirmed plain-function `TASK_REGISTRY` in `etl/tasks.py`; Celery/Redis removed from `requirements.txt`; legacy `etl_tasks.py` kept only for back-compat.
- Added a "Codebase Ground Truth" section to `SSOT.md` as the authoritative current-state snapshot.

## Version 3.1 - 2026-06-02

### Migration & Architecture Refactoring
**Breaking Change**: New architectural direction — Render Solo Mode with code-level ETL/Dashboard separation.

### Changes Made

#### New Masterplan
- **`MIGRATION_MASTERPLAN.md`** — Complete migration roadmap for Render deployment, code decoupling, and technology replacement (Celery→schedule, hybrid SQLite→pure DuckDB).
- **`MIGRATION/reflection_0_1.md`** — Subtask 0.1 research findings and architectural decision record.

#### Active Workstreams Added
- `NK_20260602_migration_solo_render_0a1b` — Render Solo Mode migration (Phase 0 complete).

#### Milestone Added
- **M10 — Render Solo Mode Migration** (In Progress, 2026-06-02).

#### Decisions Added
- Render Solo Mode Architecture (single service, supervisord, 3 processes).
- ETL-Dashboard code separation (god file split, import linting rules).
- Pure DuckDB strategy (in-memory views for Dashboard, no SQLite hybrid).

### Issues Addressed
- **Render disk sharing limitation**: Cannot share Persistent Disk across services; cannot mount disk to Cron Jobs. Solved by collapsing to single Web Service.
- **Celery/Redis complexity**: Overkill for solo maintainer, single-host, daily-batch workload. Solved by Python `schedule` library.
- **ETL-Dashboard coupling**: `pages/operational.py` and `etl_tasks.py` imports violate separation of concerns. Solved by Streamlit admin and modular `etl/` package.
- **DuckDB file lock confusion**: Double definition of `get_readonly_connection()` caused fallback to disk-locked connection. Solved by mandate: Dashboard always uses `:memory:` DuckDB over Parquet.

### Files Modified
- `SSOT.md` — Added M10, new phase, new active workstream.
- `docs/decisions.md` — Prepend Render Solo Mode and ETL separation decisions.
- `docs/ssot_changelog.md` — This entry.

### Impact Assessment
- **Maintainability**: Dramatically improved for solo maintainer; no distributed queue to debug.
- **Deployability**: Render Solo Mode fits free/low-tier Render plans (1 service + 1 disk).
- **Separation of Concerns**: C-level never sees ETL UI; maintainer never edits Dash pages for ETL fixes.

---

## Version 3.0 - 2026-02-21

### Major Refactoring
**Breaking Change**: Complete restructuring of SSOT.md from monolithic 2,000+ line document to streamlined 500-word pointer document.

### Changes Made

#### New Document Structure
- **SSOT.md** - Streamlined coordination document (500 words max)
- **docs/runbook.md** - Operational procedures and troubleshooting
- **docs/decisions.md** - Append-only decision log
- **docs/inventory_spec.md** - Inventory dashboard specification
- **docs/performance_policy.md** - Chart building and query optimization policies
- **docs/ssot_changelog.md** - This changelog document

#### Content Improvements
- Removed capability declaration section (legal disclaimer)
- Fixed placeholder ownership sections (TEAM-001 → [NAME - TBD])
- Added completion dates to all milestones
- Elevated critical blockers to top with 🚨 tagging
- Added document versioning and next review date
- Extracted detailed technical content to specialized docs

#### Issues Addressed
- **Monolithic document**: Split into focused, maintainable documents
- **Information architecture**: Clear separation of concerns
- **Version control**: Added changelog and version tracking
- **Ownership gaps**: Made placeholder status explicit
- **Critical dependencies**: Highlighted stock.quant requirement

### Files Modified
- `SSOT.md` - Complete rewrite (streamlined)
- `docs/runbook.md` - New file (operational procedures)
- `docs/decisions.md` - New file (decision log)
- `docs/inventory_spec.md` - New file (inventory specification)
- `docs/performance_policy.md` - New file (performance policies)
- `docs/ssot_changelog.md` - New file (this changelog)

### Impact Assessment
- **Maintainability**: Significantly improved through focused documents
- **Discoverability**: Better through clear document purposes
- **Onboarding**: Easier with structured documentation
- **Compliance**: Better audit trail through changelog

### Migration Notes
- All content from original SSOT.md preserved in specialized docs
- Links and references updated throughout codebase
- No breaking changes to technical implementation
- Decision log preserved with full historical context

---

## Version 2.x - Historical

### Version 2.3 - 2026-02-21
- Added profit ETL performance optimization documentation
- Updated decision log with beginning costs implementation
- Added workstream NK_20260221_beginning_costs_1f3c

### Version 2.2 - 2026-02-10  
- Added sales transaction filtering fix documentation
- Updated decision log with Feb 10 discrepancy resolution
- Added profit ETL validation evidence

### Version 2.1 - 2026-02-06
- Added profit ETL performance optimization section
- Updated decision log with performance improvements
- Added monitoring script documentation

### Version 2.0 - 2026-02-01
- Added comprehensive profit ETL documentation
- Updated milestone tracking with M6 completion
- Added inventory KPI implementation details

### Version 1.5 - 2026-01-21
- Added inventory adjustments workstream documentation
- Updated decision log with ABC analysis changes
- Added stock quant snapshot requirements

### Version 1.4 - 2026-01-19
- Added inventory KPI specification (Section 9)
- Updated milestone plan with M6
- Added workstream NK_20260119_inventory_kpis_3f2a

### Version 1.3 - 2026-01-15
- Added Odoo data sources documentation (Section 11)
- Updated decision log with data flow information
- Added derived tables documentation

### Version 1.2 - 2026-01-10
- Added validation standard (Option C)
- Updated oversight team section
- Added progress-vs-plan checklist

### Version 1.1 - 2025-12-20
- Added ETL reliability documentation
- Updated milestone tracking
- Added docker-compose usage instructions

### Version 1.0 - 2025-12-05
- Initial SSOT creation
- Basic milestone tracking
- Oversight team definition

---

## Document Standards

### Version Numbering
- **Major versions** (X.0): Structural changes, new document creation
- **Minor versions** (X.Y): Content additions, milestone updates
- **Patch versions** (X.Y.Z): Typo fixes, link updates

### Change Categories
- **Breaking Change**: Structural changes affecting document usage
- **Major Feature**: New sections or significant content additions  
- **Minor Feature**: Content updates, milestone progress
- **Documentation**: Typos, formatting, link fixes

### Review Schedule
- **Next Review**: 2026-03-07 (bi-weekly during active development)
- **Major Review**: Quarterly or after significant project changes
- **Urgent Review**: As needed for critical issues or blockers

---

## Related Documentation

### SSOT Linked Documents
- `docs/ARCHITECTURE.md` - Data lake and ETL architecture
- `DOCUMENTATION.md` - Technical documentation and ETL catalog
- `RELIABILITY.md` - ETL reliability and monitoring notes

### Project Documentation
- `docs/PROFIT_ETL_IMPLEMENTATION.md` - Profit ETL implementation guide
- `README.md` - Project overview and getting started

### External References
- Original critique that prompted refactoring (see decision log)

---

## Governance

### Approval Process
- **Structural changes**: Require project owner approval
- **Content updates**: Can be made by any team member
- **Version bumps**: Should be documented in changelog

### Quality Standards
- All documents must follow markdown formatting standards
- Links should be verified during updates
- Technical content should be validated against codebase

### Access Control
- All team members can propose changes
- Core team members can approve and merge
- Historical versions preserved in git history

---

*This changelog should be updated for every version change to the SSOT documentation.*  
*For detailed decision history, see docs/decisions.md*  
*Last updated: 2026-02-21*
