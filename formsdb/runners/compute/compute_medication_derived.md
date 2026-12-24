# Proposed medication information derived-measures

For the baseline data (can be generalized to any timepoint), medication status at the date that coincides with the associated PSYCHS. E.g., “baseline psychs”, “screening psychs”.

Then the proposed variables to be evaluated at that date are:

## Current medication use (binary TRUE/FALSE)
ap_current – antipsychotic usage
ad_current – antidepressant usage
bzd_current – benzodiazepine usage
ms_current – mood stabilizer usage
stim_current – stimulant usage

## Antipsychotic exposure
ap_hal_eq_mg_cumulative_prescribed – extent of prescribed cumulative antipsychotic exposure (continuous) 
ap_hal_eq_mg_cumulative_taken – extent of compliance-corrected cumulative antipsychotic exposure (continuous) (if it is missing, then mark it as missing)
ap_hal_eq_mg_prescribed_visit – extent of prescribed current (baseline) antipsychotic exposure (continuous) 
ap_hal_eq_mg_taken_visit – extent of compliance-corrected current antipsychotic exposure (continuous) 
ap_days – duration of exposure in days (continuous) - if a participant is taking 2 antipsychotics on the same day, then this counts as a single day
ap_history – antipsychotic use history (categorical: never / past / ongoing)
(overlaps partially with ap_current)

## Benzodiazepine exposure 
bzd_eq_mg_cumulative_prescribed – extent of prescribed cumulative benzodiazepine exposure (continuous)
bzd_eq_mg_cumulative_taken – extent of compliance-corrected cumulative benzodiazepine exposure (continuous) (if it is missing, then mark it as missing)
bzd_eq_mg_prescribed_visit – extent of prescribed current benzodiazepine exposure (continuous) 
bzd_eq_mg_taken_visit – extent of compliance-corrected current benzodiazepine exposure (continuous) 
bzd_days – duration of exposure in days (continuous) - if a participant is taking 2 benzos on the same day, then this counts as a single day
bzd_history – benzodiazepine use history (categorical: never / past / ongoing)
(overlaps partially with bzd_current)

## Psychotropic history
ever_prescribed_any_psychotropic (binary) – for now, restrict this definition to only the 5 drug classes combined: antipsychotic, antidepressant, benzodiazepine, mood stabilizer, and stimulants.
age_first_prescribed_any_psychotropic (continuous) - for now, restrict this definition to only the 5 drug classes combined: antipsychotic, antidepressant, , mood stabilizerbenzodiazepine, and stimulants.

---

# Implementation notes (`compute_medication_derived.py`)

- Output: `forms_derived.medication_derived`, one row per subject (from `data.get_all_subjects`) per timepoint (`screening`, `baseline`)
- Source: `forms_derived.medication_data`, built by `compute_medication.py`
- Measures over a period: see `compute_medication_derived_longitudinal.md`

Below, "psychotropic" means the 5 drug classes above combined.

## Extra columns

| Column | Definition |
| --- | --- |
| `subject_id`, `timepoint`, `interview_date` | Row identifiers and evaluation date |
| `days_from_consent` | `(interview_date − consent_date) + 1`, the same as in `medication_effect` |
| `inconclusive_meds` | TRUE when a 777 (MEDICATION BUT NAME UNKNOWN) or 888 (NO INFORMATION) record covers the date. A missing start date counts as covering it |
| `ap_hal_eq_mg_*_leucht` | The same 4 AP dose measures, computed with the Leucht equivalence table |

## Evaluation date

The evaluation date `T` is the PSYCHS interview date, normalized to midnight. The first available date is used:

- screening: `psychs_p1p8`, `chrpsychs_scr_interview_date`, then `hcpsychs_scr_interview_date`
- any other timepoint: `psychs_p1p8_fu`, `chrpsychs_fu_interview_date`, then (controls) `psychs_p1p8_fu_hc`, `hcpsychs_fu_interview_date`

If there is no PSYCHS date, the row is still written, with `interview_date` and all measures NULL.

## Source data rules (`compute_medication.py`)

These rules define the dates in `medication_data`. Every downstream runner depends on them.

### Start date

`start_date_source` records where `start_date` came from:

| `start_date_source` | REDCap field | `start_date` |
| --- | --- | --- |
| `first_dose` | `chrpharm_firstdose_med#`, `chrpharm_firstdose_med#_past` | The date itself |
| `onset` | `chrpharm_med#_onset`, `chrpharm_med#_onset_past`, used when the first dose is missing (for NO MEDS: used first) | The date itself |
| `from_start` | The same onset field, NO MEDS (999) only | None (NULL) |
| NULL | None | Not known |

- **"From the start"** (decided 2026-12-24): for NO MEDS, an onset of `-3` or any 1903 date (the same "not applicable" code, as a number or as a date) is an answer: no medications from the start. `start_date` stays NULL, so that it only holds recorded dates.
  - A blank onset, `-9` and 1909 dates are not known. For all other medications, `-3` and 1903 are missing dates too.
  - A NO MEDS entry with this onset but a real first dose date keeps that date, as `first_dose`.

### End date

**`end_date` is the last day the medication was taken** (inclusive), so `duration_days = (end_date − start_date) + 1`. `end_date_source` records where it came from:

| `end_date_source` | REDCap field | `end_date` |
| --- | --- | --- |
| `offset` | `chrpharm_med#_offset`, `chrpharm_med#_offset_past` | Offset − 1 day |
| `last_use` | `chrpharm_lastuse_med#` (most recent dose), used only when the offset is missing | The date itself |
| `last_contact` | `chrpharm_date_mod`, for ongoing medications | The date itself |
| NULL | None | No end date |

- **Why offset − 1** (decided 2026-12-21): the REDCap data dictionary says "Offset date is NOT the last day prescribed but the first day NOT prescribed". Using the offset itself counts one extra day per record, and makes consecutive records overlap.
- If onset = offset, `end_date` = onset, which counts as 1 day.
- **`duration_days` counts calendar days** (fixed 2026-12-24): `start_date` can include the time of the first dose. Subtracting the timestamps cut off the partial day, so these durations were one day short. The measures below were not affected: they use `duration_days` only for undated records.

### Ongoing status

`stopped_medication = False` marks a medication that was ongoing at the last contact. Its use after `end_date` is unknown.

- The status when a medication is first noted comes from `chrpharm_interm_meds_#`: "Has the newly started medication already been stopped by [visit] or is it still ongoing?" (1 = stopped, 2 = ongoing). An answer of 2 is the starting status, and later monthly answers (`chrpharm_med#_mo#`) override it.
  - Why (decided 2026-12-23): the monthly questions only start at the visit after the one where the medication was noted. Without this answer, a medication noted at the latest visit, or at month 24 (the last one), has no known status.
  - The numbering differs between the forms (see `get_interim_status_variable`). In `current_pharmaceutical_treatment_floating_med_125`, `chrpharm_interm_meds_{N-1}` is about medication N. In `..._floating_med_2650`, it is `chrpharm_interm_meds_{N}`.
- An ongoing medication can start after the last contact date, which puts `end_date` before `start_date`. The last contact date is kept as is (decided 2026-12-23).
- The status stays unknown when the last monthly answer is "stopped" but there is no offset date, or when it is "missed visit".

## Dose rules

- **AP equivalents** (haloperidol mg): `ap_hal_eq_mg_*` = dose × 50 / `constants.med_idx_drug_equivalent_dose`. The `_leucht` columns use dose × `constants.med_idx_drug_equivalent_dose_leucht`. Both are output.
- **BZD equivalents** (diazepam mg): dose × 5 / `constants.benzodiazepine_diazepam_5mg_drug_equivalent_dose`. The lookup is by medication name, as in `compute_medication_effects.py`. The table includes Z-drugs. Names not in the table (e.g. lemborexant, bromazepam) give NA mg.
- **Taken (compliance-corrected)**: prescribed × `med_compliance` / 100. NA if compliance is missing.
- **PRN / intermittent use (`med_use = 2`)** (decided 2026-12-22): daily dose = `med_dosage` × `med_frequency_per_month` / 30.4375, for prescribed and taken alike. See `effective_daily_dose` in `formsdb/helpers/medication.py`; `compute_medication_effects.py` uses the same rule.
  - Why: for intermittent use, REDCap asks for the "Prescribed PRN Unit Dose (Mg)" (`chrpharm_med#_dosage_2`) and the "Number of doses taken per month on average" (`chrpharm_med#_frequency`), not for a daily dose.
  - The frequency counts doses taken, so compliance is not applied, even if one was entered. How much was prescribed is not recorded; the taken amount is the best estimate.
  - NA if the frequency is missing. A frequency of 0 gives 0 mg.
  - `*_days`, `*_history` and `*_current` describe the period of use, not the days with an intake.
  - Assumption, to be confirmed with the RPMS team: RPMS exports a single dose field for both kinds of use. Its values for intermittent use look like unit doses, and are treated as such.
- **Records of the same drug (`med_id`) supersede, they do not add up** (decided 2026-12-16): on days where several records of one drug overlap, the most recently started record supplies the dose. Different drugs add up.
  - Why: a dose change is stored as a new record for the same drug, and the old record is sometimes never closed. Adding them up would count those days twice.

## Record state at the evaluation date

All dates are normalized to days, and intervals include both ends.

| Record | State at `T` | Days taken |
| --- | --- | --- |
| start > T | Not started | None |
| start ≤ T ≤ end | Active | `[start, T]` |
| end < T, stopped or status unknown | Ended | `[start, end]` |
| end < T, `stopped_medication = False` | Started, active unknown | Unknown |
| start ≤ T, no end date | Started, active unknown | Unknown |
| start ≤ T, end < start (bad data) | Started, active unknown | Unknown |
| start missing, end < T | Started. Ended, or active unknown if `stopped_medication = False` | Unknown |
| start missing, end ≥ T | Started unknown | Unknown |
| start and end missing, past form | Started and ended | `duration_days` (unknown if missing) |
| start and end missing, current forms | Started unknown | Unknown |

- **Undated past records** (`past_pharmaceutical_treatment`, no start and no end date) are treated as taken before the date. Their `duration_days` is added to `*_days`, and dose × `duration_days` to the cumulative mg. They are assumed not to overlap with dated records. For APs, this duration comes from `lifetime_ap_exposure_screen`.
- **NO MEDS (999)** records are dropped when the subject has other medication records.

## Measure rules

The guiding rule is that a value is NA whenever missing information could change it. Below, an "earlier inconclusive record" is a 777/888 record that started on or before the date, or has no start date.

- **`*_current`**: 1 if any record of the class is active. Otherwise NA if any record may be active or `inconclusive_meds` is TRUE. Otherwise 0.
  - A known active medication gives 1 even when there is also an inconclusive record. `medication_effect` gives NA in that case.
- **`*_history`**: `ongoing` if current = 1. NA if current is NA. `past` if any record started. Otherwise NA if any record has an unknown start, or there is an earlier inconclusive record. Otherwise `never`.
- **`*_days`**: union of the days over all records of the class up to the date, plus the undated durations. NA if any started record has unknown days, any record has an unknown start, or there is an earlier inconclusive record.
- **`*_cumulative_*`**: sum over drugs and days of the daily equivalent dose, plus the undated records. NA under the same conditions as `*_days`, and also if any record that supplies days has a missing dose, equivalent or (for `taken`) compliance.
- **`*_visit`**: sum of the daily equivalent dose over the drugs active on the date. 0 if current = 0. NA if current is NA, any record may be active, `inconclusive_meds` is TRUE, or a record supplying the dose has a missing dose, equivalent or (for `taken`) compliance.
- **`ever_prescribed_any_psychotropic`**: 1 if any psychotropic record started on or before the date. Otherwise NA if a record has an unknown start, or there is an earlier inconclusive record. Otherwise 0.
- **`age_first_prescribed_any_psychotropic`** (years): `age_mos / 12 + (first_start − reference_date) / 365.25`.
  - `age_mos`: the first available of `chrdemo_age_mos_chr`, `chrdemo_age_mos_hc` and `chrdemo_age_mos2`, from `sociodemographics`.
  - `reference_date`: `chrdemo_interview_date`, falling back to the consent date.
  - `first_start`: the earliest start date among the started psychotropic records.
  - NA if never prescribed, if age is unavailable, or if any psychotropic record has an unknown start or no start date (it could be earlier).

## Runner notes

- The measures are computed directly from `medication_data`. `medication_effect` and `medication_effect_by_class` are not used, because they cannot union days across medications.
- Run order: `compute_medication.py` first. The effects, derived and longitudinal runners read its output, and the effects by class runner reads the output of the effects runner.
- `db.df_to_table(if_exists="replace")` truncates an existing table and appends to it, so it cannot add columns. A new column needs an `ALTER TABLE` in each database before the runner is run there.
- Shared helpers (equivalence factors, date parsing, PSYCHS dates, inconclusive checks) are in `formsdb/helpers/medication.py`.
- The web UI (`ampscz-db-webui`) computes the same measures at any date. `lib/medication-exposure.ts` mirrors these rules, and `lib/medication-equivalents.ts` copies the dose tables from `constants.py`. After changing either here, update them there and run `pnpm test:parity` in that repo.
