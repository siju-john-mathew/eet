# `nb_gold_fact_price_period` change log

## Scope and baseline

This documents the changes made in `nb_gold_fact_margin_price_period.py` relative to `nb_gold_fact_price_period.Notebook.notebook-content.py`

The patch follows the **December manual Excel formula version used on 10–16 December 2026** (Formula A). It **does not** implement the different formula coefficients found in the 17 December manual workbook (Formula B), nor the different coefficients in the earlier email.

## Change summary and line references

Line numbers refer to the **updated** Python file and are approximate if subsequently edited.

| Updated lines | Change | Reason |
|---|---|---|
| 76–84 | Added `CHEMICAL_COEFFICIENTS` dictionary for Propylene, Ethylene and Benzene. | Keep formula coefficients in one code-level configuration block. |
| 500–503 | Added chemical forward-calculation section **after** the existing Full Month computation. | M+1 needs the Full Month Naphtha and Brent prices. |
| 504–514 | Added `chemical_source(product_name, bucket)` helper. | Find an existing price in `fact_long` by product name and time bucket; raise an error if missing/ambiguous. |
| 518–523 | Added loop for M+1 through M+14; map M+1 to `Full month`, M+n to the M+(n−1) source bucket. | Match manual Excel's previous-bucket source mapping. |
| 524–526 | Retrieve `fx_for_bucket(bucket)` and reject missing FX. | Apply the matching forward-period EUR/USD rate. |
| 527–533 | Compute intermediate Propylene/Ethylene values, then final FX-adjusted prices. | Replace forward chemical forecast values with manual calculations. |
| 534–537 | Compute Benzene from Brent, Naphtha and **intermediate** Ethylene/Propylene values. | Match the manual Benzene formula without another final FX multiplication. |
| 538–544 | Collect and write replacements into `fact_long` for product keys 4, 6 and 1. | Feed revised values into the existing Gold pivot/write path. |

**Implementation note:** The original ICIS/Platts calculation block is retained in the updated file. The newly added block overrides its **M+1–M+14** chemical results after the Full Month calculation. This is a minimal patch, not a complete refactor or removal of the old code.

## Formulas implemented (10–16 December manual version)

For each output bucket M+n, use previous-bucket Naphtha `N` and Dated Brent `B`; for M+1, use the corresponding Full Month inputs. `FX` is EUR/USD for the **output** bucket M+n.

```text
Propylene intermediate = 1.6001 * N + 141.23
Propylene final        = Propylene intermediate * FX * 0.9885

Ethylene intermediate  = 1.4852 * N + 325.79
Ethylene final         = Ethylene intermediate * FX

Benzene final          = -434.3275437
                       + 4.884592696 * B
                       - 2.682405122 * N
                       + 0.523857219 * Ethylene intermediate
                       + 1.761713231 * Propylene intermediate
```

Benzene **does not** multiply by EUR/USD again in this December manual version.

## New helper: definition and call sites

```python
def chemical_source(product_name, bucket):
    # Looks up a product and bucket in the already assembled fact_long rows.
    ...

# Inside for month_number in range(1, 15):
naphtha = chemical_source("Naphtha Cargoes CIF NWE", source_bucket)
brent = chemical_source("Dated Brent", source_bucket)
```

It is invoked **twice per forward bucket** (28 calls per snapshot). It does not query Silver directly. It depends on product names in `dim_product` matching exactly and the required source buckets already existing in `fact_long`.

## Existing logic deliberately retained

- Silver source loading and existing pricing-bucket calculations.
- Existing `fx_for_bucket()` function.
- Existing Full Month calculation.
- Non-forward buckets (FTD, MTD, M-1, BOM) and non-chemical products.
- Existing Gold pivot/upsert structure.
- Existing incremental-snapshot selection logic.

## Important limitations and checks before use

1. **Not executed in Fabric:** The patch was checked for Python syntax only. Run it in UAT with the actual Fabric workspace and data.
2. **Already-loaded dates:** Existing incremental logic skips snapshots already in Gold. For historical comparison, use an isolated UAT target or controlled reprocessing; merely rerunning the notebook will not necessarily update 10–16 December.
3. **Full Month input discrepancy:** The 16 December manual and Fabric Excel files differ in Full Month Naphtha and Dated Brent, so M+1 may still differ despite matching formula logic.
4. **Product mapping:** Confirm `Naphtha Cargoes CIF NWE`, `Dated Brent`, and chemical product keys (Benzene=1, Propylene=4, Ethylene=6) against the actual dimension records.
5. **Missing inputs:** The new helper raises errors when a required source value or forward FX is absent; validate M+13 and M+14 source availability.
6. **Effective dating:** This patch has one hard-coded coefficient set. It does not select a formula version by business date. The 17 December workbook uses different coefficients and requires a separate approved version.
7. **Configuration scope:** Coefficients are configurable **in code only**. There is no SharePoint, Power Apps or Fabric configuration-table integration in this patch.
8. **Regression:** Reconcile Propylene, Ethylene and Benzene for M+1–M+14 against the 10, 11, 14, 15 and 16 December manual workbooks, including precision/rounding and unchanged non-chemical products.

## Expected output path

```text
Silver inputs / existing source lookups
  -> existing fact_long product and Full Month prices
  -> new chemical forward calculation and fact_long replacement
  -> existing Gold pivot/upsert to fact_price_period
  -> downstream Excel export (only after it refreshes from the updated Gold results)
```

The notebook **does not edit the Excel output directly**.
