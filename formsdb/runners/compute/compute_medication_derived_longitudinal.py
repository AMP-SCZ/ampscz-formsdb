#!/usr/bin/env python
"""
Compute longitudinal derived medication measures over a period between two
PSYCHS interview dates (e.g. baseline -> month_2), for all subjects.

Uses medication data compiled earlier in the pipeline (forms_derived.medication_data,
see compute_medication.py), and writes forms_derived.medication_derived_longitudinal.

See compute_medication_derived_longitudinal.md for the definitions and decisions.
"""
import sys
from pathlib import Path

file = Path(__file__).resolve()
parent = file.parent
ROOT = None
for parent in file.parents:
    if parent.name == "ampscz-formsdb":
        ROOT = parent
sys.path.append(str(ROOT))

# remove current directory from path
try:
    sys.path.remove(str(parent))
except ValueError:
    pass

import logging
import multiprocessing
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
from psycopg2.extensions import AsIs, register_adapter
from rich.logging import RichHandler

from formsdb import data
from formsdb.helpers import db, utils
from formsdb.helpers.medication import (
    CLASS_PREFIXES,
    DOSE_MEASURES,
    INCONCLUSIVE_MED_IDS,
    PAST_FORM,
    PSYCHOTROPIC_CLASSES,
    DoseFactorFn,
    effective_daily_dose,
    get_psychs_date,
    is_false,
    prepare_medication_df,
)

# Addresses:
# sqlalchemy.exc.ProgrammingError: (psycopg2.ProgrammingError) can't adapt type 'numpy.int64'
register_adapter(np.int64, AsIs)

MODULE_NAME = "formsdb.runners.compute.medication_derived_longitudinal"

console = utils.get_console()

logger = logging.getLogger(MODULE_NAME)
logargs = {
    "level": logging.DEBUG,
    # "format": "%(asctime)s - %(process)d - %(name)s - %(levelname)s - %(message)s",
    "format": "%(message)s",
    "handlers": [RichHandler(rich_tracebacks=True)],
}
logging.basicConfig(**logargs)

# Periods evaluated: (start timepoint, end timepoint).
# Dates are the PSYCHS interview dates at each timepoint.
PERIODS: List[Tuple[str, str]] = [("baseline", "month_2")]

# Number of missing days between two active days of the same drug that are
# still treated as continuous use (for the flags only).
# 0: only adjacent days are continuous (record ending on day d, next starting d+1).
MAX_BRIDGED_GAP_DAYS = 0

# Minimum number of consecutive days with 2+ drugs of a class for polypharmacy.
# 1: any day with 2+ drugs is polypharmacy. Since end_date is the last day taken
# (offset - 1, see compute_medication.py), clean switch handoffs no longer
# overlap, so no minimum run length is needed.
MIN_POLYPHARMACY_OVERLAP_DAYS = 1

# Per-class binary flags, in output order
FLAGS: List[str] = [
    "no_exposure",
    "continued_no_change",
    "newly_started",
    "discontinued",
    "dose_increased",
    "dose_decreased",
    "switched",
    "polypharmacy",
    "polypharmacy_started",
    "polypharmacy_stopped",
]

# Classes with exposure (mg, days) measures
EXPOSURE_CLASSES: Dict[str, str] = {
    "ap": "ANTIPSYCHOTIC",
    "bzd": "BENZODIAZEPINE",
}

# Day states
INACTIVE = 0
ACTIVE = 1
UNKNOWN = 2

Interval = Tuple[Optional[pd.Timestamp], Optional[pd.Timestamp]]


@dataclass
class DrugTimeline:
    """
    Daily state of one drug (med_id) over the window.

    Attributes:
        med_id: Medication ID.
        med_name: Medication name.
        state: Day states (INACTIVE / ACTIVE / UNKNOWN), length N.
        dose: Average daily dose (mg) on active days, from the latest-started active
            record (see effective_daily_dose). NaN if not active or dose missing.
        compliance: Compliance (%) of the record supplying the dose. NaN if missing.
    """

    med_id: int
    med_name: str
    state: np.ndarray
    dose: np.ndarray
    compliance: np.ndarray
    start_order: List[pd.Timestamp] = field(default_factory=list)


def dose_column_names(dose_prefix: str) -> Dict[str, str]:
    """
    Map of measure kind -> output column for a dose prefix.
    e.g. ap_hal_eq_mg_leucht -> ap_hal_eq_mg_longitudinal_prescribed_leucht
    """
    if dose_prefix.endswith("_leucht"):
        base = dose_prefix[: -len("_leucht")]
        suffix = "_leucht"
    else:
        base = dose_prefix
        suffix = ""
    return {
        "prescribed": f"{base}_longitudinal_prescribed{suffix}",
        "taken": f"{base}_longitudinal_taken{suffix}",
    }


def get_measure_columns() -> List[str]:
    """
    Get the list of measure columns, in output order.
    """
    columns: List[str] = ["inconclusive_meds"]
    for prefix in CLASS_PREFIXES:
        columns += [f"{prefix}_{flag}" for flag in FLAGS]
    for dose_prefix, _, _ in DOSE_MEASURES:
        columns += list(dose_column_names(dose_prefix).values())
    for prefix in EXPOSURE_CLASSES:
        columns += [f"{prefix}_days", f"{prefix}_days_percent"]
    return columns


def record_intervals(row: pd.Series) -> List[Tuple[int, Interval]]:
    """
    Map a medication record to (state, interval) pairs. Interval bounds are
    inclusive; None means unbounded.

    - start and end known, end >= start: active [start, end]. If not stopped
        (ongoing at last contact), unknown after end.
    - start known, end missing (or end < start): active on the start day (first
        dose), unknown after.
    - start missing, end known: unknown up to end (and after, if not stopped).
    - start and end missing: ignored for past forms (taken before screening),
        unknown everywhere otherwise.
    """
    start = row["start_date"]
    end = row["end_date"]
    stopped_false = is_false(row["stopped_medication"])
    one_day = pd.Timedelta(days=1)

    if pd.notna(start):
        if pd.notna(end) and end >= start:
            intervals: List[Tuple[int, Interval]] = [(ACTIVE, (start, end))]
            if stopped_false:
                intervals.append((UNKNOWN, (end + one_day, None)))
            return intervals
        # End missing, or end before start (e.g. a stale contact date used as the
        # end of an ongoing medication): the first dose date is known, so the drug
        # was taken on the start day; unknown after that.
        return [(ACTIVE, (start, start)), (UNKNOWN, (start + one_day, None))]

    if pd.notna(end):
        intervals = [(UNKNOWN, (None, end))]
        if stopped_false:
            intervals.append((UNKNOWN, (end + one_day, None)))
        return intervals

    if row["source_form"] == PAST_FORM:
        return []
    return [(UNKNOWN, (None, None))]


def interval_to_slice(
    interval: Interval, window_start: pd.Timestamp, n_days: int
) -> Optional[slice]:
    """
    Convert an inclusive date interval to a slice of window day indices.
    Returns None if the interval does not overlap the window.
    """
    lo, hi = interval
    lo_idx = 0 if lo is None else (lo - window_start).days
    hi_idx = n_days - 1 if hi is None else (hi - window_start).days
    lo_idx = max(lo_idx, 0)
    hi_idx = min(hi_idx, n_days - 1)
    if lo_idx > hi_idx:
        return None
    return slice(lo_idx, hi_idx + 1)


def build_drug_timelines(
    class_df: pd.DataFrame, window_start: pd.Timestamp, n_days: int
) -> Dict[int, DrugTimeline]:
    """
    Build per-drug daily timelines for one medication class over the window.

    When several records of the same drug are active on a day, the most recently
    started record supplies the dose (records supersede, they do not add up).
    """
    timelines: Dict[int, DrugTimeline] = {}
    if class_df.empty:
        return timelines

    # Sort by start date so later-started records overwrite earlier ones
    sorted_df = class_df.sort_values(
        by=["start_date", "med_idx"], na_position="first", kind="stable"
    )

    for _, row in sorted_df.iterrows():
        med_id = int(row["med_id"])
        timeline = timelines.get(med_id, None)
        if timeline is None:
            timeline = DrugTimeline(
                med_id=med_id,
                med_name=row["med_name"],
                state=np.full(n_days, INACTIVE, dtype=np.int8),
                dose=np.full(n_days, np.nan),
                compliance=np.full(n_days, np.nan),
            )

        dosage, compliance = effective_daily_dose(row)
        touched = False
        for state, interval in record_intervals(row):
            window_slice = interval_to_slice(interval, window_start, n_days)
            if window_slice is None:
                continue
            touched = True
            if state == ACTIVE:
                timeline.state[window_slice] = ACTIVE
                timeline.dose[window_slice] = np.nan if dosage is None else dosage
                timeline.compliance[window_slice] = (
                    np.nan if compliance is None else compliance
                )
            else:
                # Unknown never overrides a known active day
                days = timeline.state[window_slice]
                days[days == INACTIVE] = UNKNOWN

        if touched or med_id in timelines:
            timelines[med_id] = timeline

    return timelines


def get_inconclusive_mask(
    medication_df: pd.DataFrame, window_start: pd.Timestamp, n_days: int
) -> np.ndarray:
    """
    Days in the window covered by an inconclusive medication (777 / 888).
    These days are unknown for every medication class.
    """
    mask = np.zeros(n_days, dtype=bool)
    if medication_df.empty:
        return mask
    inconclusive_df = medication_df[medication_df["med_id"].isin(INCONCLUSIVE_MED_IDS)]
    for _, row in inconclusive_df.iterrows():
        start = row["start_date"]
        end = row["end_date"]
        if pd.isna(start):
            # Unknown start: treat as covering the whole window
            mask[:] = True
            continue
        if pd.notna(end) and end < start:
            end = None
        interval: Interval = (start, None if pd.isna(end) else end)
        window_slice = interval_to_slice(interval, window_start, n_days)
        if window_slice is not None:
            mask[window_slice] = True
    return mask


def bridge_gaps(timeline: DrugTimeline, max_gap_days: int) -> DrugTimeline:
    """
    Treat short inactive gaps between active days as active (for flags only).
    Bridged days carry the dose of the preceding active day.
    """
    if max_gap_days <= 0:
        return timeline

    state = timeline.state.copy()
    dose = timeline.dose.copy()
    active_idx = np.flatnonzero(state == ACTIVE)
    for prev_idx, next_idx in zip(active_idx[:-1], active_idx[1:]):
        gap = next_idx - prev_idx - 1
        if 0 < gap <= max_gap_days and np.all(state[prev_idx + 1 : next_idx] == INACTIVE):
            state[prev_idx + 1 : next_idx] = ACTIVE
            dose[prev_idx + 1 : next_idx] = dose[prev_idx]

    return DrugTimeline(
        med_id=timeline.med_id,
        med_name=timeline.med_name,
        state=state,
        dose=dose,
        compliance=timeline.compliance,
    )


def tri(witnessed: bool, uncertain: bool) -> Optional[int]:
    """
    1 if witnessed, else None if uncertain, else 0.
    """
    if witnessed:
        return 1
    if uncertain:
        return None
    return 0


def slice_timeline(timeline: DrugTimeline, pad: int, n_days: int) -> DrugTimeline:
    """
    Slice a padded timeline back to the window days.
    """
    window = slice(pad, pad + n_days)
    return DrugTimeline(
        med_id=timeline.med_id,
        med_name=timeline.med_name,
        state=timeline.state[window],
        dose=timeline.dose[window],
        compliance=timeline.compliance[window],
    )


def polypharmacy_mask(count: np.ndarray, min_days: int) -> np.ndarray:
    """
    Days that are part of a run of at least min_days consecutive days with
    2+ drugs active.
    """
    poly = count >= 2
    mask = np.zeros_like(poly)
    run_start = None
    for idx, value in enumerate(list(poly) + [False]):
        if value and run_start is None:
            run_start = idx
        elif not value and run_start is not None:
            if idx - run_start >= min_days:
                mask[run_start:idx] = True
            run_start = None
    return mask


def dilate(mask: np.ndarray, radius: int) -> np.ndarray:
    """
    True on days within radius days of a True day.
    """
    if radius <= 0 or not mask.any():
        return mask.copy()
    kernel = np.ones(2 * radius + 1, dtype=int)
    return np.convolve(mask.astype(int), kernel, mode="same") > 0


def compute_class_flags(
    padded_timelines: Dict[int, DrugTimeline],
    padded_inconclusive_mask: np.ndarray,
    pad: int,
    n_days: int,
) -> Dict[str, Optional[int]]:
    """
    Compute the binary longitudinal flags for one medication class.

    Timelines are padded by `pad` days on each side of the window, so that
    polypharmacy overlap runs crossing the window edges are measured fully.

    Transitions are only taken between known states (active / inactive) on
    consecutive days. Flags that are not witnessed by known data are NA when any
    day is unknown.
    """
    padded_bridged = [
        bridge_gaps(t, MAX_BRIDGED_GAP_DAYS) for t in padded_timelines.values()
    ]
    padded_days = n_days + 2 * pad
    if padded_bridged:
        padded_states = np.vstack([t.state for t in padded_bridged])
    else:
        padded_states = np.zeros((0, padded_days), dtype=np.int8)
    padded_unknown = (padded_states == UNKNOWN).any(axis=0) | padded_inconclusive_mask
    padded_count = (padded_states == ACTIVE).sum(axis=0)

    window = slice(pad, pad + n_days)
    # Polypharmacy days (runs of 2+ drugs long enough), and days where that is
    # uncertain because an unknown day is close enough to change the run.
    poly_day = polypharmacy_mask(padded_count, MIN_POLYPHARMACY_OVERLAP_DAYS)[window]
    poly_uncertain = dilate(padded_unknown, MIN_POLYPHARMACY_OVERLAP_DAYS - 1)[window]
    known_not_poly = ~poly_day & ~poly_uncertain

    bridged = [slice_timeline(t, pad, n_days) for t in padded_bridged]

    if bridged:
        states = np.vstack([t.state for t in bridged])  # drugs x days
    else:
        states = np.zeros((0, n_days), dtype=np.int8)

    active = states == ACTIVE
    unknown_day = (states == UNKNOWN).any(axis=0) | padded_inconclusive_mask[window]
    any_unknown = bool(unknown_day.any())
    count = active.sum(axis=0)

    started_drugs = set()
    discontinued_drugs = set()
    dose_increased = False
    dose_decreased = False
    dose_unknown = False

    for timeline in bridged:
        prev_state = timeline.state[:-1]
        next_state = timeline.state[1:]
        if np.any((prev_state == INACTIVE) & (next_state == ACTIVE)):
            started_drugs.add(timeline.med_id)
        if np.any((prev_state == ACTIVE) & (next_state == INACTIVE)):
            discontinued_drugs.add(timeline.med_id)

        both_active = (prev_state == ACTIVE) & (next_state == ACTIVE)
        prev_dose = timeline.dose[:-1][both_active]
        next_dose = timeline.dose[1:][both_active]
        if np.any(np.isnan(prev_dose)) or np.any(np.isnan(next_dose)):
            dose_unknown = True
        with np.errstate(invalid="ignore"):
            if np.any(next_dose > prev_dose):
                dose_increased = True
            if np.any(next_dose < prev_dose):
                dose_decreased = True
        # A single active day with missing dose also makes dose unknown
        if np.any(np.isnan(timeline.dose[timeline.state == ACTIVE])):
            dose_unknown = True

    n_start = int(count[0]) if n_days > 0 else 0

    flags: Dict[str, Optional[int]] = {}

    # No exposure: 0 if any day is known active
    if active.any():
        flags["no_exposure"] = 0
    elif any_unknown:
        flags["no_exposure"] = None
    else:
        flags["no_exposure"] = 1

    flags["newly_started"] = tri(len(started_drugs) > 0, any_unknown)
    flags["discontinued"] = tri(len(discontinued_drugs) > 0, any_unknown)
    flags["dose_increased"] = tri(dose_increased, any_unknown or dose_unknown)
    flags["dose_decreased"] = tri(dose_decreased, any_unknown or dose_unknown)

    switched = any(
        started != stopped
        for started in started_drugs
        for stopped in discontinued_drugs
    )
    flags["switched"] = tri(switched, any_unknown)

    # Continued without changes: on medication at start, no start / stop / dose change
    changed = (
        len(started_drugs) > 0
        or len(discontinued_drugs) > 0
        or dose_increased
        or dose_decreased
    )
    if changed:
        flags["continued_no_change"] = 0
    elif n_start == 0 and not unknown_day[0]:
        flags["continued_no_change"] = 0
    elif any_unknown or dose_unknown:
        flags["continued_no_change"] = None
    else:
        flags["continued_no_change"] = 1

    any_poly_uncertain = bool(poly_uncertain.any())
    flags["polypharmacy"] = tri(
        bool(poly_day[0] or poly_day[-1]),
        bool(poly_uncertain[0] or poly_uncertain[-1]),
    )
    flags["polypharmacy_started"] = tri(
        bool(known_not_poly[0] and poly_day.any()), any_poly_uncertain
    )
    flags["polypharmacy_stopped"] = tri(
        bool(poly_day[0] and known_not_poly.any()), any_poly_uncertain
    )

    return flags


def compute_exposure_days(
    timelines: Dict[int, DrugTimeline],
    inconclusive_mask: np.ndarray,
    n_days: int,
) -> Tuple[Optional[int], Optional[float]]:
    """
    Days with at least one drug of the class active (no gap bridging), and the
    percentage of the window.

    NA if some day has no known active drug but an unknown state.
    """
    if timelines:
        states = np.vstack([t.state for t in timelines.values()])
    else:
        states = np.zeros((0, n_days), dtype=np.int8)

    active_day = (states == ACTIVE).any(axis=0)
    unknown_day = (states == UNKNOWN).any(axis=0) | inconclusive_mask

    if np.any(unknown_day & ~active_day):
        return None, None

    days = int(active_day.sum())
    return days, days / n_days * 100


def compute_exposure_mg(
    timelines: Dict[int, DrugTimeline],
    inconclusive_mask: np.ndarray,
    factor_fn: DoseFactorFn,
) -> Dict[str, Optional[float]]:
    """
    Cumulative equivalent dose over the window (prescribed and compliance-corrected).

    NA if any day is unknown, or a dose / equivalent / compliance (for taken) is
    missing on an active day.
    """
    result: Dict[str, Optional[float]] = {"prescribed": None, "taken": None}

    if inconclusive_mask.any():
        return result
    if any(np.any(t.state == UNKNOWN) for t in timelines.values()):
        return result

    prescribed_total = 0.0
    taken_total: Optional[float] = 0.0
    for timeline in timelines.values():
        active = timeline.state == ACTIVE
        if not active.any():
            continue
        factor = factor_fn(timeline.med_id, timeline.med_name)
        doses = timeline.dose[active]
        if factor is None or np.any(np.isnan(doses)):
            return result
        daily_prescribed = doses * factor
        prescribed_total += float(daily_prescribed.sum())

        compliance = timeline.compliance[active]
        if taken_total is None or np.any(np.isnan(compliance)):
            taken_total = None
        else:
            taken_total += float((daily_prescribed * compliance / 100).sum())

    result["prescribed"] = prescribed_total
    result["taken"] = taken_total
    return result


def compute_period_measures(
    medication_df: pd.DataFrame,
    window_start: pd.Timestamp,
    window_end: pd.Timestamp,
) -> Dict[str, Any]:
    """
    Compute all longitudinal measures over the window [window_start, window_end].
    """
    n_days = (window_end - window_start).days + 1
    measures: Dict[str, Any] = {}

    # Pad the timelines so polypharmacy runs crossing the window edges are
    # measured fully. All other measures use the window days only.
    pad = max(MIN_POLYPHARMACY_OVERLAP_DAYS - 1, 0)
    padded_start = window_start - pd.Timedelta(days=pad)
    padded_days = n_days + 2 * pad

    padded_inconclusive_mask = get_inconclusive_mask(
        medication_df, padded_start, padded_days
    )
    inconclusive_mask = padded_inconclusive_mask[pad : pad + n_days]
    measures["inconclusive_meds"] = bool(inconclusive_mask.any())

    padded_class_timelines: Dict[str, Dict[int, DrugTimeline]] = {}
    class_timelines: Dict[str, Dict[int, DrugTimeline]] = {}
    for med_class in PSYCHOTROPIC_CLASSES:
        if medication_df.empty:
            class_df = medication_df
        else:
            class_df = medication_df[medication_df["med_class"] == med_class]
        padded = build_drug_timelines(
            class_df=class_df, window_start=padded_start, n_days=padded_days
        )
        padded_class_timelines[med_class] = padded
        class_timelines[med_class] = {
            med_id: slice_timeline(timeline, pad, n_days)
            for med_id, timeline in padded.items()
            if np.any(timeline.state[pad : pad + n_days] != INACTIVE)
        }

    for prefix, med_class in CLASS_PREFIXES.items():
        flags = compute_class_flags(
            padded_timelines=padded_class_timelines[med_class],
            padded_inconclusive_mask=padded_inconclusive_mask,
            pad=pad,
            n_days=n_days,
        )
        for flag in FLAGS:
            measures[f"{prefix}_{flag}"] = flags[flag]

    for dose_prefix, med_class, factor_fn in DOSE_MEASURES:
        mg = compute_exposure_mg(
            timelines=class_timelines[med_class],
            inconclusive_mask=inconclusive_mask,
            factor_fn=factor_fn,
        )
        for kind, column in dose_column_names(dose_prefix).items():
            measures[column] = mg[kind]

    for prefix, med_class in EXPOSURE_CLASSES.items():
        days, days_percent = compute_exposure_days(
            timelines=class_timelines[med_class],
            inconclusive_mask=inconclusive_mask,
            n_days=n_days,
        )
        measures[f"{prefix}_days"] = days
        measures[f"{prefix}_days_percent"] = days_percent

    return measures


def get_subject_medication_derived_longitudinal(
    config_file: Path, subject_id: str
) -> List[Dict[str, Any]]:
    """
    Compute longitudinal medication measures for a subject, one record per period.
    """
    subject_results: List[Dict[str, Any]] = []
    measure_columns = get_measure_columns()

    med_info = data.get_all_medication_info(config_file=config_file)
    subject_medication_data = data.get_subject_medication_data(
        subject_id=subject_id,
        config_file=config_file,
    )
    medication_df = prepare_medication_df(
        medication_df=subject_medication_data, med_info=med_info
    )

    timepoint_dates: Dict[str, Optional[pd.Timestamp]] = {}
    for start_timepoint, end_timepoint in PERIODS:
        for timepoint in (start_timepoint, end_timepoint):
            if timepoint not in timepoint_dates:
                timepoint_dates[timepoint] = get_psychs_date(
                    config_file=config_file,
                    subject_id=subject_id,
                    timepoint=timepoint,
                )

    for start_timepoint, end_timepoint in PERIODS:
        start_date = timepoint_dates[start_timepoint]
        end_date = timepoint_dates[end_timepoint]

        result: Dict[str, Any] = {
            "subject_id": subject_id,
            "start_timepoint": start_timepoint,
            "end_timepoint": end_timepoint,
            "start_date": start_date,
            "end_date": end_date,
            "period_days": None,
        }

        if start_date is None or end_date is None or end_date <= start_date:
            result.update({column: None for column in measure_columns})
            subject_results.append(result)
            continue

        result["period_days"] = (end_date - start_date).days + 1

        try:
            measures = compute_period_measures(
                medication_df=medication_df,
                window_start=start_date,
                window_end=end_date,
            )
        except Exception as e:
            logger.error(
                f"{subject_id}@{start_timepoint}->{end_timepoint}: "
                f"Error computing measures: {e}"
            )
            raise e

        result.update(measures)
        subject_results.append(result)

    return subject_results


def process_subject_wrapper(params: Tuple[Path, str]) -> List[Dict[str, Any]]:
    """
    Process a single subject's longitudinal medication measures.
    """
    config_file, subject_id = params
    return get_subject_medication_derived_longitudinal(
        config_file=config_file, subject_id=subject_id
    )


def compile_medication_derived_longitudinal(config_file: Path) -> pd.DataFrame:
    """
    Compute longitudinal medication measures for all subjects.
    """
    raw_data: List[Dict[str, Any]] = []

    subjects = data.get_all_subjects(config_file=config_file)

    num_processes = multiprocessing.cpu_count()
    logger.info(f"Using {num_processes} processes for parallel computation.")
    params = [(config_file, subject_id) for subject_id in subjects]

    with multiprocessing.Pool(processes=int(num_processes)) as pool:
        with utils.get_progress_bar() as progress:
            task = progress.add_task("Processing subjects...", total=len(params))
            for returned_result in pool.imap_unordered(process_subject_wrapper, params):
                raw_data.extend(returned_result)
                progress.update(task, advance=1)

    columns = [
        "subject_id",
        "start_timepoint",
        "end_timepoint",
        "start_date",
        "end_date",
        "period_days",
    ]
    columns += get_measure_columns()
    derived_df = pd.DataFrame(raw_data, columns=columns)

    int_cols = ["period_days"]
    int_cols += [f"{prefix}_{flag}" for prefix in CLASS_PREFIXES for flag in FLAGS]
    int_cols += [f"{prefix}_days" for prefix in EXPOSURE_CLASSES]
    for col in int_cols:
        derived_df[col] = (
            pd.to_numeric(derived_df[col], errors="coerce").round(0).astype("Int64")
        )

    float_cols = [f"{prefix}_days_percent" for prefix in EXPOSURE_CLASSES]
    for dose_prefix, _, _ in DOSE_MEASURES:
        float_cols += list(dose_column_names(dose_prefix).values())
    for col in float_cols:
        derived_df[col] = pd.to_numeric(derived_df[col], errors="coerce").astype(
            "Float64"
        )

    derived_df["inconclusive_meds"] = derived_df["inconclusive_meds"].astype("boolean")
    for col in ["start_date", "end_date"]:
        derived_df[col] = pd.to_datetime(derived_df[col], errors="coerce")

    derived_df = derived_df.sort_values(
        by=["subject_id", "start_timepoint", "end_timepoint"]
    )
    derived_df = derived_df.convert_dtypes()

    return derived_df


def update_medication_derived_longitudinal(config_file: Path) -> None:
    """
    Compute longitudinal medication measures and overwrite the
    forms_derived.medication_derived_longitudinal table.
    """
    derived_df = compile_medication_derived_longitudinal(config_file=config_file)

    logger.info(f"Number of longitudinal medication records: {len(derived_df)}")
    logger.info(
        "Overwriting the medication_derived_longitudinal table in the database "
        "with the new data."
    )
    db.df_to_table(
        config_file=config_file,
        df=derived_df,
        table_name="medication_derived_longitudinal",
        schema="forms_derived",
        if_exists="replace",
    )


if __name__ == "__main__":
    console.rule(f"[bold red]{MODULE_NAME}")

    config_file = utils.get_config_file_path()
    console.print(f"Using config file: {config_file}")

    try:
        utils.configure_logging(
            config_file=config_file, module_name=MODULE_NAME, logger=logger
        )
    except KeyError:
        logger.warning(
            f"No [logging] entry for {MODULE_NAME} in {config_file}. "
            "Logging to console only."
        )

    logger.info("Computing longitudinal derived medication measures...")
    update_medication_derived_longitudinal(config_file=config_file)
    logger.info("Done!")
