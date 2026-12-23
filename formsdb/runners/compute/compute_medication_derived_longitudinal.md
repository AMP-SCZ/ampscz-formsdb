# Proposed longitudinal medication information derived-measures

For longitudinal analyses we propose defining a set of binary (yes/no) variables referencing any given period of time (e.g., between baseline to month2). Each of those variables would be applied for each of the 5 psychotropic drug classes: antipsychotic, antidepressant, benzodiazepine, mood stabilizer, and stimulants.

## Longitudinal variables (binary, for each psychotropic drug class, during a selected period of time):
No exposure during the period
Continued medication without changes
Newly started medication
Discontinued medication
Increased dose
Decreased dose
Switched drug within class
Polypharmacy within class – 2+ drugs within same class at baseline or month two 
Polypharmacy started – 1 drug within class -> 2 drugs within class. At baseline they did not have polypharmacy and then if at any point in the 2-month period they started a new drug in the same class then it is considered polypharmacy started. 
Polypharmacy stopped – 2 drugs within class -> 1 drug within class. At baseline they had polypharmacy within drug class and then if at any point in the 2-month period they stopped a drug in the same class then it is considered polypharmacy stopped. 

## Antipsychotic exposure for the period between baseline and month 2
ap_hal_eq_mg_longitudinal_prescribed – extent of prescribed cumulative antipsychotic exposure (continuous) 
ap_hal_eq_mg_longitudinal_taken – extent of compliance-corrected cumulative antipsychotic exposure (continuous) (if it is missing, then mark it as missing)
ap_days_percent – duration of exposure in days (continuous) during the longitudinal period, expressed as a percentage of days (essentially normalizing the data). If a participant is taking 2 antipsychotics on the same day, then this counts as a single day.

## Benzodiazepine exposure for the period between baseline and month 2
bzd_eq_mg_longitudinal_prescribed – extent of prescribed cumulative benzodiazepine exposure (continuous)
bzd_eq_mg_longitudinal_taken – extent of compliance-corrected cumulative benzodiazepine exposure (continuous) (if it is missing, then mark it as missing)
bzd_days_percent – duration of exposure in days (continuous) during the longitudinal period, expressed as a percentage of days (essentially normalizing the data). If a participant is taking 2 benzos on the same day, then this counts as a single day.

---

# Implementation notes (`compute_medication_derived_longitudinal.py`)

Output table: `forms_derived.medication_derived_longitudinal`. There is one row per subject (from `data.get_all_subjects`) per period.

Source data: `forms_derived.medication_data` (built by `compute_medication.py`). Helpers shared with `compute_medication_derived.py` are in `formsdb/helpers/medication.py`.

## Periods
- Periods are configured in `PERIODS = [("baseline", "month_2")]`. A period is a (start timepoint, end timepoint) pair. To swap the period or add one, edit this list; the columns do not change.
- Each end of a period is the PSYCHS interview date:
  - screening: `psychs_p1p8`, `chrpsychs_scr_interview_date`, then `hcpsychs_scr_interview_date`
  - any other timepoint: `psychs_p1p8_fu`, `chrpsychs_fu_interview_date`, then (controls) `psychs_p1p8_fu_hc`, `hcpsychs_fu_interview_date`
- The window `[start_date, end_date]` includes both ends, so `period_days = (end − start) + 1`.
- If either date is missing, or `end_date <= start_date`, the row is still written, with all measures NULL.
- Columns besides the measures: `subject_id, start_timepoint, end_timepoint, start_date, end_date, period_days, inconclusive_meds`. `inconclusive_meds` is TRUE when a 777/888 record overlaps the window.

## Per-drug daily timeline (core method)
Every measure is derived from a daily timeline for each drug in the window. Each day of each drug is `active` (with a dose), `inactive` or `unknown`. `end_date` is the last day taken: since 2026-12-21, `compute_medication.py` converts the REDCap offset date (the first day NOT prescribed) to offset − 1. How a record maps to days:
- start and end known, end ≥ start → active on `[start, end]`. If `stopped_medication = False` (ongoing at the last contact, which was used as the end date), the days after the end are unknown.
- start known, but end missing or end < start → active on the start day only (the first dose is known), unknown after that.
  - This changes the approved plan, which had such days unknown from the start date on. The change lets a dose change recorded on the start day be witnessed. The cross-sectional runner still treats these records as "possibly active".
  - Found in the data: some ongoing medications have an `end_date` (the last contact date) that is *earlier* than their start date, e.g. BI59853. A stale contact date is the likely cause.
- start missing, end known → unknown up to the end, and also after it if not stopped.
- start and end missing → ignored for `past_pharmaceutical_treatment` (taken before screening), unknown on every day otherwise.
- Days covered by a 777/888 record are unknown for every class. A missing start date means the whole window is covered.

**Same-drug records supersede, they do not add up.** In the medication forms, a dose change is stored as a new record for the same `med_id`. Before the end date fix, the old record's offset date (= the new record's onset) was read as a day taken, so the two overlapped on the handoff day. Since the fix, clean handoffs are adjacent instead. Old records are sometimes never closed and overlap for months (e.g. CG97315, quetiapine 150 mg and 250 mg). When several records of one drug are active on a day, the **most recently started** record sets that day's dose and compliance.

`compute_medication_derived.py` (cross-sectional) now uses the same supersede rule for its mg measures (user decision, 2026-12-16).

## Decisions
User-confirmed:
- **Drug identity = `med_id`**: oral and LAI forms are different drugs (e.g. aripiprazole 305 vs 547), so oral → LAI is a switch.
- **Gap tolerance ≤ 1 day**: only adjacent days are continuous (a record ending on day d followed by one starting on d+1). Set by `MAX_BRIDGED_GAP_DAYS = 0`, the number of missing days bridged; bridging applies to the flags only.
- **Switched**: a drug A of the class is discontinued and a different drug B of the class is newly started, both inside the window. Other drugs may continue.
- **Polypharmacy stopped**: 2+ drugs active at the start, and fewer than 2 (1 or 0) on some day in the window.
- **Minimum polypharmacy overlap = 1 day** (`MIN_POLYPHARMACY_OVERLAP_DAYS = 1`, user decision 2026-12-21): any day with 2+ drugs of the class is a polypharmacy day.
  - History: on 2026-12-16 this was set to 2 days, to ignore the single overlap day in switch handoffs (drug A's last day = drug B's first day). Those overlaps turned out to come from reading the offset date as a day taken. After the end date fix (see Findings), the 2-day rule removed nothing spurious, so it went back to 1.
  - The code still supports a larger minimum. Timelines are padded by `MIN_POLYPHARMACY_OVERLAP_DAYS − 1` days on each side of the window (0 at the current setting), so that a run crossing an edge is measured in full.
- **Polypharmacy started / stopped follow the "witnessed" rule** used by the other flags: 1 when seen on known days, otherwise NA if anything that could change the result is unknown.

Additional definitions:
- Polypharmacy: the start day or the end day is a polypharmacy day.
- Polypharmacy started: the start day is known not to be polypharmacy, and some day in the window is a polypharmacy day.
- Polypharmacy stopped: the start day is a polypharmacy day, and some day in the window is known not to be polypharmacy.
- Dose increased / decreased: per drug, the daily dose (`med_dosage`, or its average for intermittent use) of the same `med_id` goes up / down between two consecutive active days. It is not the class total and not equivalence-converted. A drug can be both increased and decreased in the same window.
- Newly started / discontinued: a drug goes inactive → active / active → inactive between two consecutive days in the window. A drug active on the start day, even one started that day, is part of the start regimen.
- Continued without changes: at least 1 drug active at the start, and no start, stop or dose change in the window.
- All flags are independent binaries, not mutually exclusive categories.
- PRN / intermittent use: the average daily dose (`med_dosage` × `med_frequency_per_month` / 30.4375) is used, the same as in the cross-sectional runner (user decision, 2026-12-22). The dose change flags compare this average too, so a change from PRN to daily use, or in frequency, counts as a dose change. A missing frequency is a missing dose.

## Missing data (flags)
"Witnessed" means shown by days with known states only. Transitions are only taken between two consecutive known days.
- `newly_started`, `discontinued`, `switched`: 1 if witnessed. Otherwise NA if any day of any drug in the class (or a 777/888 day) is unknown. Otherwise 0.
- `dose_increased`, `dose_decreased`: the same, and also NA if a dose is missing on an active day.
- `no_exposure`: 0 if any day is known active. Otherwise NA if any day is unknown. Otherwise 1.
- `continued_no_change`: 0 if a change is witnessed, or no drug is active on a known start day. Otherwise NA if any day is unknown or a dose is missing. Otherwise 1.
- `polypharmacy`: 1 if witnessed at the start or the end. Otherwise NA if an unknown day lies within `MIN_POLYPHARMACY_OVERLAP_DAYS − 1` days of the start or the end. Otherwise 0.
- `polypharmacy_started`, `polypharmacy_stopped`: 1 if witnessed. Otherwise NA if any window day is close enough to an unknown day to change its polypharmacy status. Otherwise 0.
- A day is "known not polypharmacy" when it is not a polypharmacy day and has no unknown day within `MIN_POLYPHARMACY_OVERLAP_DAYS − 1` days.

## AP / BZD exposure in the window
- `*_longitudinal_prescribed`: sum over days and drugs of the daily equivalent dose.
  - AP: haloperidol mg, from `constants.med_idx_drug_equivalent_dose`. The `_leucht` columns use the Leucht table.
  - BZD: diazepam mg.
- `*_longitudinal_taken`: the same, multiplied by the compliance of the record supplying the dose.
- The mg measures are NA if any day is unknown, or a dose, equivalent or compliance (for taken) is missing on an active day.
- `ap_days`, `bzd_days`: days with at least 1 drug of the class active. Overlapping drugs count once per day, and gaps are not bridged.
- `*_days_percent` = days / `period_days` × 100. Days and percent are NA only if some day has no known active drug but an unknown state. A day already known to be active counts either way.

## Findings
- PSYCHS month_2 interview dates can be far from the nominal month 2. In the first full run (2026-12-16), `period_days` ranged from 2 to 681, with a median of 70 (e.g. BI27478: 2024-04-02 → 2024-11-13). `period_days` is output so that analyses can filter or normalize.
- First full run: 3,517 rows (one per subject). 1,490 have a valid baseline → month_2 window. 29 windows overlap a 777/888 record.
- In ad-hoc SQL, `event_name LIKE 'month_2%'` also matches `month_24`. The runner uses `data.get_variable`, which matches `'%month_2_arm%'` and does not have this problem.
- **Cross-drug handoff overlap** (before the end date fix): the supersede rule only applies within a single `med_id`. When drug A ends on the same day drug B starts (a switch), that one day has 2 drugs active, which can set the polypharmacy flags. In the first full run:
  - Before the minimum-overlap rule, measured without padding: `polypharmacy_started = 1` in 38 rows. 10 of them came from a single day with 2+ drugs inside the window, and all 10 were switches (e.g. CM18195 AD).
  - `polypharmacy = 1`: 107 rows, of which 5 came from a single day. Most others had more than 7 days with 2+ drugs.
  - Some of those 1-day cases were edge effects: the overlap continues beyond the window (e.g. JE42307). Padding handles these.
  - Multi-day cross-tapers of 2–7 days: 4 `polypharmacy_started` rows. These still count as polypharmacy.
- Verified cases:
  - GW09340 AD: a sertraline 225 → 250 mg handoff with trazodone added later gives `dose_increased = 1`, `newly_started = 1`, `polypharmacy_started = 1`, `switched = 0` and `discontinued = 0`. This is the supersede rule working.
  - BI55063 AD: a clean bupropion 150 → 300 mg handoff, with 2 other ADs continuing, gives started 0, discontinued 0, `dose_increased = 1`, `polypharmacy = 1` and `polypharmacy_started = 0`.
- After the minimum-overlap rule (rerun 2026-12-16), `polypharmacy_started = 1` went from 20 to 15 rows for AD, 7 to 6 for AP and 3 to 1 for BZD. Rows that are both `ad_switched = 1` and `ad_polypharmacy_started = 1` went from 8 to 3.
- Consistency checks on the full table, all with 0 violations:
  - `no_exposure = 1` ⇒ `days_percent = 0`
  - `continued_no_change = 1` ⇒ `days_percent = 100`
  - `switched = 1` ⇒ `newly_started = 1` and `discontinued = 1`
  - `polypharmacy_started = 1` ⇒ `no_exposure = 0`
  - `polypharmacy_stopped = 1` ⇒ `polypharmacy = 1`
  - baseline `ap_current = 1` (cross-sectional table) ⇒ `ap_no_exposure = 0`
- Switching the cross-sectional runner to the supersede rule changed only its mg columns: 1–25 rows per column out of 7,034 (e.g. `ap_hal_eq_mg_cumulative_prescribed`: 23, `bzd_eq_mg_cumulative_prescribed`: 20). No other columns changed.
- **End date fix (2026-12-21)**:
  - Finding: the REDCap data dictionary says the offset date is "NOT the last day prescribed but the first day NOT prescribed".
  - About 93% of stopped records take their end date from the offset field (9,799 records; 398 use the last-use date).
  - Before the fix, every one of these records had one extra active day. That one day was behind the handoff overlaps described above: 874 record pairs had one record's offset equal to the next record's onset in the same class (550 same drug, 324 different drugs).
  - Fix, a user decision: `compute_medication.py` stores `end_date = offset − 1`, plus a new `end_date_source` column. Details are in `compute_medication_derived.md` under "End date fix".
- Rebuild after the end date fix (3,517 rows, 1,490 valid windows):
  - 3 rows lost `inconclusive_meds`, because 777/888 records also end a day earlier (29 → 26 windows overlap a 777/888 record). These 3 rows account for most NA ↔ value changes across the flags.
  - Other flag changes: at most 5 rows per column. When the offset day fell on the window end, the stop is now witnessed inside the window, e.g. `ad_discontinued` +5 and `ad_polypharmacy_stopped` +4 (8 → 12). The same day had made it look like a dose change, so `ap_dose_increased` and `ad_dose_increased` each went down by 4.
  - Exposure: `ap_days` changed in 24 rows and `bzd_days` in 13. The mg columns changed in 4–25 rows. All of these went down or to NA.
  - Consistency checks: still 0 violations. The `ap_current` check only counts rows with a valid window; the 7 rows with no month_2 date, or a month_2 date before baseline, are NA by design.
- **`MIN_POLYPHARMACY_OVERLAP_DAYS` after the fix**: rerun in memory with the minimum set to 1 and compared with 2.
  - `polypharmacy_started` and `polypharmacy_stopped` are identical for every class.
  - `ad_polypharmacy` is 69 vs 66 rows. `stim_polypharmacy` is identical (9 rows), with 2 fewer NA.
  - The 3 extra AD rows (JE11532, SH06201, SH16210) have 2 ADs known active on the start day and unknown after that. They are real polypharmacy. The 2-day rule sets them to NA because only 1 day is known.
  - So, after the fix, the 2-day rule no longer removes any artifacts. It only turns some real start-day polypharmacy into NA. Decision (user, 2026-12-21): go back to 1. `forms_derived.medication_derived_longitudinal` was rebuilt with 1. The rebuilt table matched the in-memory min-1 run exactly, and the consistency checks still give 0 violations.
