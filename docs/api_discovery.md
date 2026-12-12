# MoSPI IIP API – Discovery Findings (Phase 1)

Everything below was verified on **11 Dec 2026** by calling the live API and reading the
official OpenAPI file `https://esankhyiki.mospi.gov.in/layout/swagger_user_iip.yaml`.
Nothing is assumed.

## Endpoint

| Item | Value |
|---|---|
| Base URL | `https://api.mospi.gov.in` (the `esankhyiki.mospi.gov.in/api/...` path returns 404) |
| Data endpoint | `GET /api/iip/getIIPData` |
| Reference endpoint | `GET /api/iip/getIipBaseYear` → available base years and frequencies |
| Authentication | None required. Optional `Authorization: Bearer <token>`; without it you are served as guest |
| Rate limit | Per IP. HTTP **429** with `{"msg": "...", "statusCode": false, "retryAfter": 60}` |

## Parameters

| Parameter | Required | Notes |
|---|---|---|
| `frequency` | yes | `Monthly` or `Annually`. Anything else → HTTP **500** `{"error": "Please check the input parameters passed"}`. Missing → HTTP **400** |
| `base_year` | no | `1993-94`, `2004-05`, `2011-12`, `2022-23`; comma-separated allowed |
| `financial_year` | no | **Annually only**, e.g. `2025-26` (ignored for Monthly) |
| `year` | no | **Monthly only**, calendar year e.g. `2026` |
| `month_code` | no | Monthly only, `1`–`12` |
| `type` | no | `General`, `Sectoral`, `Use-based category`, `All` |
| `category_code`, `subcategory_code` | no | codes (category 1–14, sub-category like `022022-0001`) |
| `limit` | no | records per page, **1–200**, default 10. `limit>200` → HTTP **400** `{"success": false, "message": "Limit cannot be greater than 200"}` |
| `page` | no | 1-based page number |
| `viz_req` | no | `true` returns the whole filtered set without pagination (for charts) |

**Pagination:** the Swagger UI "first 10 records" note is only the default `limit`. The full
dataset is retrieved with `limit=200` and `page=1..meta_data.totalPages`. The pipeline
verifies that the pages add up to `meta_data.totalRecords`.

## Response envelope

```json
{
  "data": [ { ...record... } ],
  "meta_data": {"page": 1, "totalRecords": 17239, "totalPages": 87, "recordPerPage": 200},
  "msg": "Data fetched successfully",
  "statusCode": true
}
```

No matching rows → **HTTP 200** with `{"data": [], "msg": "No Data Found", "statusCode": true}`
(no `meta_data`). The pipeline treats this as status `NO_DATA`, never as a successful load.

## Record fields (real)

| Field | Monthly | Annually | Type in JSON | Notes |
|---|---|---|---|---|
| `base_year` | ✓ | ✓ | string | e.g. `2022-23` |
| `year` | ✓ | ✓ | **int** (Monthly) / **string** (Annually) | Monthly = calendar year `2026`; Annually = financial year `2025-26` |
| `month` | ✓ | – | string | full English name, e.g. `October` |
| `type` | ✓ | ✓ | string | `General`, `Sectoral`, `Use-based category` |
| `category` | ✓ | ✓ | string | 14 distinct values |
| `sub_category` | ✓ | ✓ | string | `""` for category totals |
| `index` | ✓ | ✓ | **string** | numeric value as text, e.g. `"126.3"` |
| `growth_rate` | ✓ | ✓ | string or **null** | YoY growth published by MoSPI |

## Full-dataset profile (all pages downloaded once)

| | Monthly | Annually |
|---|---|---|
| Records | 17,239 | 1,405 |
| Base years | 1993-94 (5,382), 2004-05 (4,461), 2011-12 (5,547), 2022-23 (1,849) | 1993-94, 2004-05, 2011-12, 2022-23 |
| Coverage of the General index | 1993-94: Apr 1994–Jun 2011 · 2004-05: Apr 2005–Mar 2017 · 2011-12: Apr 2012–Mar 2026 · 2022-23: Apr 2023–Oct 2026 | 1994-95 → 2025-26 |
| `growth_rate` null | 345 | 26 |
| `sub_category` empty | 5,312 | 434 |
| Duplicate rows when paging through the **whole** dataset | 3 repeated, 3 silently missing (see below) | 0 |

### Consequences for the design
1. **Base-year series overlap** (e.g. Apr 2024 exists in both 2011-12 and 2022-23). Index
   levels from different base years are not comparable → every growth calculation is
   partitioned by `base_year`.
2. **Category labels changed** between series (`Mining` → `Mining & Quarrying`,
   `Electricity` → `Electricity & Gas Supply`, new `Water Supply, Sewerage & Waste Management`)
   → harmonised `sector_group` column.
3. Monthly and annual records have different `year` semantics → separate silver tables.
4. Numbers arrive as strings → cast to `NUMERIC` in silver.
5. **Pagination over large result sets is unstable.** Paging through all 17,239 monthly rows
   (`limit=200`, 87 pages) returned 3 rows twice (2011-12 Mining, Jul 2012 / Aug 2014 / Sep 2016)
   and silently skipped 3 others (2004-05 Mining, same months) - the row count still matched
   `totalRecords`. Requesting one partition at a time (one month / one financial year, always
   a single page of < 200 rows) returned all 17,239 unique rows. This is why the pipeline makes
   one request per partition, and why a de-duplication step with an audit trail exists.
