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

Output table: `forms_derived.medication_derived`. There is one row per subject (from `data.get_all_subjects`) per timepoint (`screening`, `baseline`).

Source data: `forms_derived.medication_data` (built by `compute_medication.py`). The runner computes the measures directly from this table and does not use `medication_effect` / `medication_effect_by_class`, because those tables cannot union days across medications.

## Evaluation date
The evaluation date is the PSYCHS interview date (normalized to midnight):
- screening: `psychs_p1p8` → `chrpsychs_scr_interview_date`, then `hcpsychs_scr_interview_date`
- baseline: `psychs_p1p8_fu` → `chrpsychs_fu_interview_date`, then (controls) `psychs_p1p8_fu_hc` → `hcpsychs_fu_interview_date`

If there is no PSYCHS date, the row is still written, with `interview_date` and all measures NULL.

## Extra columns
- `subject_id`, `timepoint`, `interview_date`
- `days_from_consent`: `(interview_date - consent_date) + 1`, the same as `medication_effect`
- `inconclusive_meds`: TRUE when a 777 (MEDICATION BUT NAME UNKNOWN) or 888 (NO INFORMATION) record covers the date. A missing start date counts as covering the date.
- `ap_hal_eq_mg_*_leucht`: the same 4 AP dose measures, computed with the Leucht table

## Decisions
- **AP equivalents**: `ap_hal_eq_mg_*` = dose × 50 / `constants.med_idx_drug_equivalent_dose` (haloperidol mg). `*_leucht` = dose × `constants.med_idx_drug_equivalent_dose_leucht`. Both tables are output.
- **BZD equivalents**: diazepam mg, dose × 5 / `constants.benzodiazepine_diazepam_5mg_drug_equivalent_dose`. The lookup is by medication name, as in `compute_medication_effects.py`. It includes Z-drugs; names not in the table (e.g. lemborexant, bromazepam) give NA mg.
- **PRN / intermittent use (`med_use = 2`)**: daily dose = `med_dosage` × `med_frequency_per_month` / 30.4375, for prescribed and taken alike (user decision, 2026-12-22). See `effective_daily_dose` in `formsdb/helpers/medication.py`.
  - Why: for intermittent use REDCap asks for the "Prescribed PRN Unit Dose (Mg)" (`chrpharm_med#_dosage_2`) and the "Number of doses taken per month on average" (`chrpharm_med#_frequency`), not for a daily dose. Before, the unit dose was counted once per day.
  - The frequency counts doses taken, so compliance (not asked for intermittent use) is not applied, even if one was entered. How much was prescribed is not recorded; the taken amount is the best estimate.
  - NA if the frequency is missing. A frequency of 0 gives 0 mg.
  - `*_days`, `*_history` and `*_current` describe the period of use, not the days with an intake.
  - RPMS exports a single dose field for both kinds of use. Its intermittent values look like unit doses, and are treated as such. To be confirmed with the RPMS team.
  - `compute_medication_effects.py` uses the same rule since 2026-12-23. Before, it counted the unit dose once per day. `medication_effect`, and then `medication_effect_by_class`, need a rerun to pick this up.
- **Taken (compliance-corrected)**: prescribed × `med_compliance / 100`. NA if compliance is missing.
- **Undated past records** (`past_pharmaceutical_treatment` with no start and no end date): they count as started before the date ("past"). Their `duration_days` is added to `*_days` and dose × `duration_days` is added to the cumulative mg. They are assumed not to overlap with dated records. For APs this duration comes from `lifetime_ap_exposure_screen`.
- **`end_date` is the last day the medication was taken** (inclusive). The REDCap offset field is "NOT the last day prescribed but the first day NOT prescribed". Since 2026-12-21, `compute_medication.py` stores offset − 1 for offset-ended records; see "End date fix" below.
- **Record state at the date `T`**. All dates are normalized to days and intervals are inclusive of both ends.
  - start ≤ T ≤ end → active. Days taken = `[start, T]`.
  - end < T and stopped → ended. Days taken = `[start, end]`.
  - end < T and `stopped_medication = False` (ongoing at last contact) → active unknown, days unknown.
  - start ≤ T, no end date → active unknown, days unknown. This matches the "potential" logic in `medication_effect`.
  - end < start (bad data) → active unknown, days unknown.
  - start missing and end < T → started, days unknown.
  - start missing and end ≥ T or missing (current forms) → started unknown.
- **`*_current`**: 1 if any record of the class is active. Otherwise NA if any record may be active or `inconclusive_meds` is TRUE. Otherwise 0. A known active medication still gives 1 when there is also an inconclusive record; `medication_effect` would give NA in that case.
- **`*_history`**: `ongoing` if current = 1. NA if current is NA. `past` if any record started. Otherwise NA if any record has an unknown start, or a 777/888 record started on or before the date. Otherwise `never`.
- **`*_days`**: union of days over all records of the class up to the date, so 2 drugs on the same day count as 1 day. Undated durations are added on top. NA if any contributing record has unknown days, any record has an unknown start, or a 777/888 record started on or before the date.
- **`*_cumulative_*`**: sum over drug-days of the daily equivalent dose. Different drugs add up.
  - **Records of the same drug (`med_id`) supersede, they do not add up**: on days where several records of one drug overlap, the most recently started record supplies the dose.
    - A dose change is stored as a new record for the same drug. Before the end date fix, the old record's offset date (= the new record's onset) was read as a day taken, so the two records overlapped on the handoff day. Since the fix, clean handoffs no longer overlap. The rule is still needed for the records below, and for end dates that come from the last use or last contact dates.
    - Old records are sometimes never closed (e.g. CG97315, quetiapine 150 mg and 250 mg overlapping for months).
    - Summing per record would count those days twice. This was the original behavior; the user approved the change on 2026-12-16. Example: GW63683 baseline `bzd_eq_mg_cumulative_prescribed` went from 7,910 to 7,890, which removes 2 double-counted handoff days.
  - Undated records (duration only) are added on top.
  - NA under the same conditions as `*_days`, and also if any record that supplies days has a missing dose, missing equivalent or (for `taken`) missing compliance. This is the "if it is missing, then mark it as missing" rule.
- **`*_visit`**: sum over drugs active on the date of the daily equivalent dose. For each drug, the dose comes from the most recently started active record (supersede rule). 0 if current = 0. NA if current is NA, any record may be active, `inconclusive_meds` is TRUE, or any active record has a missing dose, equivalent or compliance.
- **`ever_prescribed_any_psychotropic`**: 1 if any record of the 5 classes started on or before the date. Otherwise NA if a record has an unknown start, or a 777/888 record started on or before the date. Otherwise 0.
- **`age_first_prescribed_any_psychotropic`** (years): `age_mos / 12 + (first_start − reference_date) / 365.25`.
  - `age_mos` is the first of `chrdemo_age_mos_chr`, `chrdemo_age_mos_hc`, `chrdemo_age_mos2` from `sociodemographics`.
  - `reference_date` is `chrdemo_interview_date`, falling back to the consent date.
  - `first_start` is the earliest start date among started records of the 5 classes.
  - NA if never prescribed, if any started psychotropic record has no start date (it could be earlier), or if age is unavailable.
- **NO MEDS (999)** is dropped when the subject has other medication records.

## End date fix (2026-12-21)
- Finding: the REDCap data dictionary note for `chrpharm_med#_offset` and `chrpharm_med#_offset_past` says "Offset date is NOT the last day prescribed but the first day NOT prescribed". `compute_medication.py` was storing the offset date itself as `end_date`, and every downstream runner read `end_date` as a day taken. So each offset-ended record counted one extra day.
- Fix, a user decision: `compute_medication.py` now stores `end_date = offset − 1`, so `end_date` always means the last day taken.
  - If onset = offset (45 records), `end_date` = onset, which counts as 1 day.
  - A new column `end_date_source` records where the end date came from:
    - `offset`: 9,799 records
    - `last_use` (`chrpharm_lastuse_med#`, the most recent dose, used only when offset is missing): 398
    - `last_contact` (`chrpharm_date_mod`, for ongoing meds): 3,740
    - NULL (no end date): 1,653
  - `duration_days` is now `(end − start) + 1`, which keeps its meaning of days taken.
- Rebuild of `forms_derived.medication_data`: `end_date` and `end_days_from_consent` moved back 1 day for 9,754 records, and `last_visit_interest` changed for 88. No other column changed.
- `df_to_table(if_exists="replace")` empties the table and then appends rows, so it cannot add a new column. The column was added with `ALTER TABLE forms_derived.medication_data ADD COLUMN end_date_source text` before the rebuild. Other databases need the same ALTER before this runner runs there.
- Effect on this table (7,034 rows; every change goes down or to NA):
  - `ap_days`: 204 rows; `bzd_days`: 193
  - `*_cumulative_*`: 57–185 rows per column
  - `*_visit`: 5–12 rows
  - `*_current`: 4–11 rows, where the visit fell on the offset date, so the drug had already stopped
  - `*_history`: 13–15 rows
  - `inconclusive_meds`: 6 rows
  - `age_first_prescribed_any_psychotropic`: 2 rows
- `compute_medication_effects.py` and `compute_medication_effects_by_class.py` also read `end_date` as inclusive (`end_date >= target`). They become correct the next time they run; their tables have not been rebuilt yet.

Shared helpers (equivalence factors, date parsing, PSYCHS dates, inconclusive checks) are in `formsdb/helpers/medication.py`. They are also used by `compute_medication_derived_longitudinal.py`.

The web UI (`ampscz-db-webui`) computes the same measures at any date. `lib/medication-exposure.ts` mirrors these rules and `lib/medication-equivalents.ts` copies the dose tables from `constants.py`. After changing either here, update them there and run `pnpm test:parity` in that repo.

Not done yet: DAG wiring (`cron/dags/v3/formsdb_compute.py`) and `[logging]` entries in the config files. The runner logs to the console only when its `[logging]` entry is missing.
