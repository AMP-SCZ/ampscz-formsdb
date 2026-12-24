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

- Output: `forms_derived.medication_derived_longitudinal`, one row per subject (from `data.get_all_subjects`) per period
- Source: `forms_derived.medication_data`, built by `compute_medication.py`
- Source data rules, dose rules and measures at a single date: see `compute_medication_derived.md`

## Flag columns

Each longitudinal variable is output per drug class as `{class}_{flag}` (e.g. `ap_switched`), with class prefixes `ap`, `ad`, `bzd`, `ms` and `stim`. The flags are independent, not mutually exclusive categories.

| Variable | Flag | Rule |
| --- | --- | --- |
| No exposure | `no_exposure` | No drug of the class is active on any day |
| Continued without changes | `continued_no_change` | At least 1 drug active at the start, and no start, stop or dose change |
| Newly started | `newly_started` | A drug goes from inactive to active |
| Discontinued | `discontinued` | A drug goes from active to inactive |
| Increased dose | `dose_increased` | The daily dose of a drug goes up between two consecutive active days |
| Decreased dose | `dose_decreased` | The daily dose of a drug goes down between two consecutive active days |
| Switched drug | `switched` | A drug is discontinued and a different drug of the class is newly started. Other drugs may continue |
| Polypharmacy | `polypharmacy` | 2+ drugs on the start day or the end day |
| Polypharmacy started | `polypharmacy_started` | No polypharmacy on the start day, and polypharmacy on some day of the window |
| Polypharmacy stopped | `polypharmacy_stopped` | Polypharmacy on the start day, and fewer than 2 drugs (1 or 0) on some day of the window |

## Extra columns

| Column | Definition |
| --- | --- |
| `subject_id`, `start_timepoint`, `end_timepoint` | Row identifiers |
| `start_date`, `end_date`, `period_days` | The window and its length in days |
| `inconclusive_meds` | TRUE when a 777 (MEDICATION BUT NAME UNKNOWN) or 888 (NO INFORMATION) record overlaps the window |
| `ap_days`, `bzd_days` | Days with at least 1 drug of the class active. `*_days_percent` = days / `period_days` × 100 |
| `ap_hal_eq_mg_longitudinal_*_leucht` | The same AP dose measures, computed with the Leucht equivalence table |

## Periods

- Periods are (start timepoint, end timepoint) pairs, set in `PERIODS = [("baseline", "month_2")]`. To change or add a period, edit this list; the columns do not change.
- Each end of a period is the PSYCHS interview date (see "Evaluation date" in `compute_medication_derived.md`).
- The window `[start_date, end_date]` includes both ends, so `period_days = (end_date − start_date) + 1`.
- If either date is missing, or `end_date <= start_date`, the row is still written, with all measures NULL.
- Interview dates can be far from the nominal timepoint, so windows vary widely in length. Use `period_days` to filter or normalize.

## Daily timeline

Every measure is derived from a daily timeline for each drug in the window. Each day is `active` (with a dose), `inactive` or `unknown`.

| Record | Days |
| --- | --- |
| start and end known, end ≥ start | Active on `[start, end]`. Unknown after the end if `stopped_medication = False` (ongoing at the last contact) |
| start known, end missing or end < start | Active on the start day, unknown after that |
| start missing, end known | Unknown up to the end, and also after it if `stopped_medication = False` |
| start and end missing, past form | Ignored (taken before screening) |
| start and end missing, current forms | Unknown on every day |

- **A known start day counts as active even when the end is unknown.** The first dose is known, and this lets a dose change recorded on that day be seen. The cross-sectional runner treats these records as "possibly active" instead.
- An end before the start usually comes from an ongoing medication whose last contact date is older than its start date.
- Days covered by a 777/888 record are unknown for every class. A missing start date means the whole window is covered.
- An unknown day never overrides a day known to be active for the same drug.
- Records of the same drug supersede, they do not add up: the most recently started record active on a day sets that day's dose and compliance.

## Decisions

- **Drug identity = `med_id`**: oral and LAI forms are different drugs (e.g. aripiprazole 305 and 547), so oral → LAI is a switch.
- **Only adjacent days are continuous**: a record ending on day d followed by one starting on d+1. `MAX_BRIDGED_GAP_DAYS = 0` sets the number of missing days bridged. Bridging applies to the flags only, never to the exposure measures.
- **Any day with 2+ drugs of the class is a polypharmacy day** (`MIN_POLYPHARMACY_OVERLAP_DAYS = 1`, decided 2026-12-21).
  - Why: `end_date` is the last day taken, so a clean switch from one drug to another has no overlap day, and there is no artifact to filter out. A 2-day minimum would only turn real polypharmacy into NA when the following day is unknown.
  - Cross-tapers therefore count as polypharmacy.
  - The code supports a larger minimum. Timelines are then padded by `MIN_POLYPHARMACY_OVERLAP_DAYS − 1` days on each side of the window, so that a run crossing an edge is measured in full.
- **Starts and stops are changes between two consecutive days in the window.** A drug active on the start day, even one started that day, is part of the start regimen.
- **Dose changes are per drug** (same `med_id`), using `med_dosage`. They are not based on the class total, and not converted to equivalents. A drug can have both an increase and a decrease in the same window.
- **PRN / intermittent use** (decided 2026-12-22): the average daily dose is used, as in the cross-sectional runner. The dose change flags compare this average too, so a change from PRN to daily use, or in frequency, counts as a dose change. A missing frequency is a missing dose.

Example: a subject on one antidepressant moves to a higher dose of it, entered as a new record, and later adds a second antidepressant. This gives `dose_increased = 1`, `newly_started = 1` and `polypharmacy_started = 1`, but `switched = 0` and `discontinued = 0`.

## Missing data

### Flags

A flag is 1 when it is "witnessed", meaning shown by days with known states only. Otherwise it is NA if anything that could change the result is unknown. Changes are only read between two consecutive known days. Below, "any day is unknown" covers any drug of the class and any 777/888 day.

- `newly_started`, `discontinued`, `switched`: 1 if witnessed. Otherwise NA if any day is unknown. Otherwise 0.
- `dose_increased`, `dose_decreased`: the same, and also NA if a dose is missing on an active day.
- `no_exposure`: 0 if any day is known active. Otherwise NA if any day is unknown. Otherwise 1.
- `continued_no_change`: 0 if a change is witnessed, or no drug is active on a known start day. Otherwise NA if any day is unknown or a dose is missing. Otherwise 1.
- `polypharmacy`: 1 if witnessed at the start or the end. Otherwise NA if the start or end day is uncertain. Otherwise 0.
- `polypharmacy_started`, `polypharmacy_stopped`: 1 if witnessed. Otherwise NA if any day of the window is uncertain. Otherwise 0.

For the polypharmacy flags, a day is uncertain when it is within `MIN_POLYPHARMACY_OVERLAP_DAYS − 1` days of an unknown day. At the current setting, that is the unknown day itself. A day is known not to be polypharmacy when it is neither a polypharmacy day nor uncertain.

### Exposure

- `*_longitudinal_*`: sum over days and drugs of the daily equivalent dose, in haloperidol mg (AP) or diazepam mg (BZD). NA if any day is unknown, or a dose, equivalent or (for `taken`) compliance is missing on an active day.
- `*_days`, `*_days_percent`: NA only if some day has no known active drug but an unknown state. A day already known to be active counts either way.

## Consistency checks

These should hold for every row with a valid window:

- `no_exposure = 1` ⇒ `days_percent = 0` (AP and BZD)
- `continued_no_change = 1` ⇒ `days_percent = 100` (AP and BZD)
- `switched = 1` ⇒ `newly_started = 1` and `discontinued = 1`
- `polypharmacy_started = 1` ⇒ `no_exposure = 0`
- `polypharmacy_stopped = 1` ⇒ `polypharmacy = 1`
- baseline `ap_current = 1` in `medication_derived` ⇒ `ap_no_exposure = 0`, for periods that start at baseline

In ad-hoc SQL, `event_name LIKE 'month_2%'` also matches `month_24`. Use `'%month_2_arm%'`, as `data.get_variable` does.
