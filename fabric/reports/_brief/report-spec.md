# Report Spec

Status: **draft for approval.** Nothing in `fabric/reports/` is authored until this spec is approved.
Mode: sufficient-input fast path of `powerbi-report-cli` planning (audience, model schema, page plan and visual
intent are fixed by the v2.6 brief, so no broad design catalogue was loaded).

## Report identity
- Report name: `inventory_rpt_replenishment` (Fabric naming standard: `[project]_rpt_[purpose]`)
- Semantic model: `inventory_sm_replenishment` (Direct Lake, `fabric/semantic-models/`)
- Audience: a customer's data-platform and governance team looking at a medallion demo; secondarily the presenter.
- Primary purpose: a **minimal one-page proof** that Power BI reads the Gold tables, so the lineage in the catalog can
  be followed from a number in this report back to the source CSV column. It is not a product dashboard.
- Delivery target: local PBIR only. It is deployed by `scripts/deploy_powerbi.py` in the gated lab phase (that script
  rewrites the binding to the deployed model and stops on any name collision). Nothing is published by this
  authoring step.

## Semantic model binding
- Entry mode:          Local Model
- Workspace name:      not applicable (Local Model; the deploy script binds to the deployed model)
- Workspace ID:        not applicable
- Model name:          inventory_sm_replenishment
- Model ID:            not applicable
- connectionString:    byPath `../inventory_sm_replenishment.SemanticModel`

## User decisions and constraints
- Scope: one page, six visuals, no drillthrough, no bookmarks.
- Page count: 1
- Interactivity: no navigation (single page). **No slicers and no cross-visual filtering.** The two model tables have
  different grains and are deliberately not related, so a slicer or a click on a bar could filter only one of the two
  tables and the page would show a half-filtered state. Visual interactions are switched off instead.
- Design direction: plain, calm operational look. Friendly names exist **only** in this report (per-visual display
  names and titles); model tables and columns keep the exact Gold names because the catalog matches them by name.
- Publishing: not in this step (see delivery target).
- Tooling: `powerbi-report-author` and Power BI Desktop 2.161 are installed; `powerbi-modeling-mcp` is not, and is not
  needed (the model is not edited here). Node is available.
- Model edit permissions: none needed; the model is already complete.
- Accessibility: WCAG AA text contrast, colour is never the only carrier of meaning, alt text on every data visual.
- Data caveats: Desktop cannot load Direct Lake data from a local TMDL model, so **screenshots taken before the lab
  phase show layout and empty visuals, not data**. Data rendering is verified in the lab against the deployed model.

## Narrative
- Core story: which sites are at risk of running short, how many units the proposals add up to, and which
  site/product pairs to order first.
- Audience promise: every number on the page traces to a Gold column in the catalog.
- Key questions answered:
  1. How many units should we order in total, and how many site/product pairs are at risk?
  2. Which sites carry the most proposed units?
  3. Which site/product pairs need the largest orders?

## Design identity (from the `design` mode Step 1)
- Tone: Plain operational: light neutral canvas, one blue accent, Segoe UI, generous whitespace, no decoration.
- Signature: a thin colour-keyed accent on each KPI card that reuses the colour of the same measure in the chart and
  table below, so the eye links a card to its detail.
- Brownfield delta: not applicable (new report).

## Page plan (archetypes from the `design` mode Step 3)
1. Replenishment need by site and product
   - Archetype: Operational Monitor
   - Layout variant: A, because the page has a KPI strip over exactly two equal-weight panels (a ranking and a
     detail table) and no time dimension (there is a single snapshot date).
   - Purpose: show the order volume, the at-risk count and where the need sits.
   - Visuals: four KPI cards, one bar chart, one table.
   - Fields/measures:
     - Cards: `gd_fct_replenishment[Suggested Units]`, `gd_agg_inventory_site[Proposed Units]`,
       `gd_agg_inventory_site[At Risk Pairs]`, `gd_agg_inventory_site[At Risk Share]`
     - Bar: `gd_agg_inventory_site[site_name]` by `gd_agg_inventory_site[Proposed Units]`, sorted high to low
     - Table: `gd_fct_replenishment` columns `site_id`, `product_id`, `on_hand_units`, `reorder_point_units`,
       `target_stock_units`, `suggested_units`, sorted by `suggested_units` high to low
   - Slicers/interactions: none (see above).
   - Friendly names, report only (per-visual `displayName` on the field projection, and visual titles):

     | Field | Shown as |
     |---|---|
     | `gd_agg_inventory_site[site_name]` | Site |
     | `gd_agg_inventory_site[Proposed Units]` | Proposed units |
     | `gd_fct_replenishment[site_id]` | Site ID |
     | `gd_fct_replenishment[product_id]` | Product ID |
     | `gd_fct_replenishment[on_hand_units]` | On hand |
     | `gd_fct_replenishment[reorder_point_units]` | Reorder point |
     | `gd_fct_replenishment[target_stock_units]` | Target stock |
     | `gd_fct_replenishment[suggested_units]` | Suggested order |

     Measure names on the cards are already business-friendly and stay as they are.

## Design system summary
- Theme name + base palette: `inventory_plain` adapted from `references/design/assets/base.json`; canvas `#F3F2F1`,
  cards and panels white, text `#201F1E`, accent family Okabe-Ito (colour-blind safe).
- Color semantics: Suggested Units `#0072B2`, Proposed Units `#009E73`, At Risk Pairs `#D55E00`, At Risk Share
  `#CC79A7`. Used as the card accent stripe and as the bar/table emphasis for the same measure; values are set in the
  dark neutral text colour, not in the accent.
- Typography pairing: Segoe UI Semibold (titles, card values) over Segoe UI (labels, table).
- Layout pattern: 12 x 12 grid on a 1920 x 1080 canvas, 32 px margin, 24 px gutter, snapped to 8 px.
- Accessibility commitments: text contrast at least 4.5:1 (accent colours are fills and stripes, not text); sort order
  stated on the visual; alt text on every data visual; no information carried by colour alone.

## Model requirements
- Existing measures: `Suggested Units`, `Replenishment Proposals`, `Proposed Units`, `At Risk Pairs`,
  `Inventory Pairs`, `At Risk Share`.
- New measures: none.
- New calculated columns: none.
- Relationship/sort requirements: none. No relationship, by design (different grains). One table per visual.

## Canonical design contract

```yaml
Design Brief:
  generated_by: powerbi-report-cli
  contract_version: 1
  mode: greenfield
  design_identity:
    tone: "Plain operational: light neutral canvas, one blue accent, Segoe UI, generous whitespace, no decoration"
    signature: "Colour-keyed accent stripe on each KPI card, reused for the same measure in the chart and table"
  archetype: Operational Monitor
  navigation_model: none
  color_map:
    - measure: gd_fct_replenishment[Suggested Units]
      color: "#0072B2"
      tint: "#DEEFFF"
    - measure: gd_agg_inventory_site[Proposed Units]
      color: "#009E73"
      tint: "#DDF3EB"
    - measure: gd_agg_inventory_site[At Risk Pairs]
      color: "#D55E00"
      tint: "#FFE8D5"
    - measure: gd_agg_inventory_site[At Risk Share]
      color: "#CC79A7"
      tint: "#F7E6F0"
  pages:
    - name: "Replenishment need by site and product"
      role: landing
      archetype: Operational
      layout_variant: A
      variant_rationale: "A KPI strip over two equal-weight panels fits one snapshot date with a ranking and a detail list; there is no time series to feature."
      navigation: []
      page_background: "#F3F2F1"
      layout_summary: "Title band on top, a strip of four KPI cards, then a site ranking on the left and the proposal table on the right."
      layout_contract:
        canvas:
          width: 1920
          height: 1080
          margin: 32
          gutter: 24
          snap: 8
        grid:
          columns: 12
          rows: 12
          regions:
            header:    [1, 1, 13, 2]
            kpis:      [1, 2, 13, 4]
            site_rank: [1, 4, 7, 13]
            proposals: [7, 4, 13, 13]
        placements:
          - id: page_title
            region: header
            kind: textbox
            text: "Where stock falls below the reorder point, and what to order"
            purpose: "State the question the page answers before any number."
          - id: suggested_units_card
            region: kpis
            kind: cardVisual
            purpose: "How many units do the proposals ask us to order in total?"
            field_bindings: gd_fct_replenishment[Suggested Units]
            color_strategy: measure_match
            slot: 1
            of: 4
          - id: proposed_units_card
            region: kpis
            kind: cardVisual
            purpose: "How many units do the at-risk sites need, summed per site?"
            field_bindings: gd_agg_inventory_site[Proposed Units]
            color_strategy: measure_match
            slot: 2
            of: 4
          - id: at_risk_pairs_card
            region: kpis
            kind: cardVisual
            purpose: "How many site/product pairs are below their reorder point?"
            field_bindings: gd_agg_inventory_site[At Risk Pairs]
            color_strategy: measure_match
            slot: 3
            of: 4
          - id: at_risk_share_card
            region: kpis
            kind: cardVisual
            purpose: "What share of all tracked site/product pairs is at risk?"
            field_bindings: gd_agg_inventory_site[At Risk Share]
            color_strategy: measure_match
            slot: 4
            of: 4
          - id: proposed_units_by_site
            region: site_rank
            kind: barChart
            purpose: "Which sites carry the most proposed units?"
            field_bindings:
              Category: gd_agg_inventory_site[site_name]
              Y: gd_agg_inventory_site[Proposed Units]
            sort_policy: value_desc
            color_strategy: measure_match
          - id: replenishment_proposals
            region: proposals
            kind: tableEx
            purpose: "Which site/product pairs need the largest orders?"
            field_bindings:
              - gd_fct_replenishment[site_id]
              - gd_fct_replenishment[product_id]
              - gd_fct_replenishment[on_hand_units]
              - gd_fct_replenishment[reorder_point_units]
              - gd_fct_replenishment[target_stock_units]
              - gd_fct_replenishment[suggested_units]
            sort_policy: value_desc
            color_strategy: none
        space_audit:
          content_cell_count: 132
          placed_cell_count: 132
          empty_cell_pct: 0
          unplaced_regions: []
          largest_region:
            name: site_rank
            pct_of_content: 41
          balance_rationale: "The KPI strip takes 2 of 11 content rows; the ranking and the proposal table share the remaining 9 rows equally (41% each). The table needs the width for six columns and the bar chart for site labels. No footer or dead band is reserved."
  interaction_pattern:
    drill_targets: []
    cross_filter_rules: "None between all visuals: the two tables are not related, so filtering one visual would filter only some of the others."
  accessibility:
    alt_text_strategy: "chart+structure: name the measure, the dimension and the sort order"
    contrast_notes: "Accent colours are used for fills and stripes only; all text is #201F1E on white or #F3F2F1 (above 4.5:1). Colour is never the only carrier of meaning: every card and column is labelled."
  theme:
    base: "references/design/assets/base.json adapted to the plain operational tone"
    user_overrides: "none; new report"
```

## Implementation notes
- Model changes: none.
- PBIR/report authoring: `fabric/reports/inventory_rpt_replenishment.Report/` with `definition.pbir` bound by path to
  `../inventory_sm_replenishment.SemanticModel`; one page; friendly names only as `displayName` on field projections
  and as visual titles; page-level visual interactions set to none.
- Validation: `powerbi-report-author` validate after each batch; JSON parses; one page and six visuals plus the title
  textbox; Desktop preview and screenshots for layout. `scripts/powerbi_defs.py` (`report_files`) and
  `tests/test_deploy_powerbi.py` are re-checked against the authored report.
- Desktop screenshot verification: layout only. A local Direct Lake model has no data in Desktop; data rendering is
  checked in the gated lab phase on the deployed model.
- Publishing boundary: none in this step. The lab phase deploys with `scripts/deploy_powerbi.py`.
- Risks: (1) Direct Lake over the S3 Iceberg shortcuts is unproven, so the report may render empty until the lab
  check passes or the fallback is used; (2) Desktop preview may not open a local Direct Lake model at all, in which
  case the layout is checked from the PBIR and the screenshot is taken in the service during the lab phase.
