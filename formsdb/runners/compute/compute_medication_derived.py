#!/usr/bin/env python
"""
Compute derived medication measures at the PSYCHS interview date (screening and
baseline), for all subjects.

Uses medication data compiled earlier in the pipeline (forms_derived.medication_data,
see compute_medication.py), and writes forms_derived.medication_derived.

See compute_medication_derived.md for the definitions and decisions.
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
    PAST_FORM,
    PSYCHOTROPIC_CLASSES,
    DoseFactorFn,
    date_has_inconclusive_medication,
    get_psychs_date,
    has_inconclusive_medication_before,
    is_false,
    parse_date,
    prepare_medication_df,
    record_daily_doses,
    sum_or_none,
    to_float,
)

# Addresses:
# sqlalchemy.exc.ProgrammingError: (psycopg2.ProgrammingError) can't adapt type 'numpy.int64'
register_adapter(np.int64, AsIs)

MODULE_NAME = "formsdb.runners.compute.medication_derived"

console = utils.get_console()

logger = logging.getLogger(MODULE_NAME)
logargs = {
    "level": logging.DEBUG,
    # "format": "%(asctime)s - %(process)d - %(name)s - %(levelname)s - %(message)s",
    "format": "%(message)s",
    "handlers": [RichHandler(rich_tracebacks=True)],
}
logging.basicConfig(**logargs)

# Timepoints evaluated (PSYCHS interview date)
TIMEPOINTS: List[str] = ["screening", "baseline"]





AGE_MONTHS_VARIABLES: List[str] = [
    "chrdemo_age_mos_chr",
    "chrdemo_age_mos_hc",
    "chrdemo_age_mos2",
]
AGE_DATE_VARIABLE = "chrdemo_interview_date"

DAYS_PER_YEAR = 365.25










# Classes with *_days and *_history measures
EXPOSURE_CLASSES: Dict[str, str] = {
    "ap": "ANTIPSYCHOTIC",
    "bzd": "BENZODIAZEPINE",
}


def get_measure_columns() -> List[str]:
    """
    Get the list of derived measure columns, in output order.
    """
    columns: List[str] = ["inconclusive_meds"]
    columns += [f"{prefix}_current" for prefix in CLASS_PREFIXES]

    for dose_prefix, _, _ in DOSE_MEASURES:
        if dose_prefix.endswith("_leucht"):
            base = dose_prefix[: -len("_leucht")]
            suffix = "_leucht"
        else:
            base = dose_prefix
            suffix = ""
        columns += [
            f"{base}_cumulative_prescribed{suffix}",
            f"{base}_cumulative_taken{suffix}",
            f"{base}_prescribed_visit{suffix}",
            f"{base}_taken_visit{suffix}",
        ]

    for prefix in EXPOSURE_CLASSES:
        columns += [f"{prefix}_days", f"{prefix}_history"]

    columns += [
        "ever_prescribed_any_psychotropic",
        "age_first_prescribed_any_psychotropic",
    ]
    return columns


def dose_column_names(dose_prefix: str) -> Dict[str, str]:
    """
    Map of measure kind -> output column for a dose prefix.
    e.g. ap_hal_eq_mg_leucht -> ap_hal_eq_mg_cumulative_prescribed_leucht
    """
    if dose_prefix.endswith("_leucht"):
        base = dose_prefix[: -len("_leucht")]
        suffix = "_leucht"
    else:
        base = dose_prefix
        suffix = ""
    return {
        "cumulative_prescribed": f"{base}_cumulative_prescribed{suffix}",
        "cumulative_taken": f"{base}_cumulative_taken{suffix}",
        "prescribed_visit": f"{base}_prescribed_visit{suffix}",
        "taken_visit": f"{base}_taken_visit{suffix}",
    }












def get_age_reference(
    config_file: Path,
    subject_id: str,
    consent_date: Optional[pd.Timestamp],
) -> Optional[Tuple[float, pd.Timestamp]]:
    """
    Get the subject's age (in months) and the date at which that age applies.

    Uses the sociodemographics form: the first available of the
    chrdemo_age_mos_* variables, at chrdemo_interview_date (falling back to the
    consent date).

    Returns:
        Optional[Tuple[float, pd.Timestamp]]: (age in months, reference date),
            or None if not available.
    """
    select_cols = ", ".join(
        f"form_data ->> '{variable}' AS {variable}"
        for variable in AGE_MONTHS_VARIABLES + [AGE_DATE_VARIABLE]
    )
    query = f"""
    SELECT {select_cols}
    FROM forms.forms
    WHERE subject_id = '{subject_id}' AND
        form_name = 'sociodemographics';
    """
    df = db.execute_sql(config_file=config_file, query=query)

    for _, row in df.iterrows():
        age_months = None
        for variable in AGE_MONTHS_VARIABLES:
            age_months = to_float(row[variable])
            if age_months is not None and age_months > 0:
                break
            age_months = None
        if age_months is None:
            continue

        reference_date = parse_date(row[AGE_DATE_VARIABLE])
        if reference_date is None:
            reference_date = consent_date
        if reference_date is None:
            continue
        return age_months, reference_date

    return None




def record_state(
    row: pd.Series, target_date: pd.Timestamp
) -> Dict[str, Any]:
    """
    Get the state of a medication record at the target date.

    Returns:
        Dict[str, Any]:
            - started (Optional[bool]): record started on or before target date
                (None if unknown)
            - active (Optional[bool]): medication being taken on target date
                (None if unknown)
            - days (Optional[int]): days taken up to (and including) the target date
                (None if unknown, only meaningful when started is True)
            - interval (Optional[Tuple[Timestamp, Timestamp]]): dated interval
                taken up to the target date, if known
    """
    start = row["start_date"]
    end = row["end_date"]
    stopped_false = is_false(row["stopped_medication"])

    state: Dict[str, Any] = {
        "started": None,
        "active": None,
        "days": None,
        "interval": None,
    }

    if pd.notna(start):
        if start > target_date:
            state["started"] = False
            state["active"] = False
            return state

        state["started"] = True
        if pd.isna(end):
            # Started, end unknown: could still be ongoing
            return state
        if end < start:
            # Bad data: end before start
            return state
        if target_date <= end:
            state["active"] = True
            state["interval"] = (start, target_date)
            state["days"] = (target_date - start).days + 1
            return state

        # end < target_date
        if stopped_false:
            # Ongoing at last contact (end), unknown after that
            return state
        state["active"] = False
        state["interval"] = (start, end)
        state["days"] = (end - start).days + 1
        return state

    # Start date unknown
    if row["source_form"] == PAST_FORM and pd.isna(end):
        # Undated past medication: taken before screening
        state["started"] = True
        state["active"] = False
        duration = to_float(row.get("duration_days", None))
        if duration is not None and duration >= 0:
            state["days"] = int(round(duration))
        return state

    if pd.notna(end) and end < target_date:
        state["started"] = True
        state["active"] = None if stopped_false else False
        return state

    # Unknown if started by target date
    return state






def compute_current(
    states: List[Dict[str, Any]], inconclusive_at_date: bool
) -> Optional[int]:
    """
    Current use of a medication class.

    1 if any record is active, NA if any record may be active (or an inconclusive
    medication covers the date), 0 otherwise.
    """
    if any(state["active"] is True for state in states):
        return 1
    if inconclusive_at_date or any(state["active"] is None for state in states):
        return None
    return 0


def compute_history(
    states: List[Dict[str, Any]],
    current: Optional[int],
    inconclusive_before: bool,
) -> Optional[str]:
    """
    Use history of a medication class: never / past / ongoing.
    """
    if current == 1:
        return "ongoing"
    if current is None:
        # ongoing vs past (vs never) cannot be determined
        return None
    if any(state["started"] is True for state in states):
        return "past"
    if inconclusive_before or any(state["started"] is None for state in states):
        return None
    return "never"


def compute_days(
    states: List[Dict[str, Any]], inconclusive_before: bool
) -> Optional[int]:
    """
    Number of days a medication class was taken, up to (and including) the target
    date. Overlapping records count once per day. Undated records (duration only)
    are added on top.

    NA if any contributing record has an unknown duration.
    """
    if inconclusive_before:
        return None
    if any(state["started"] is None for state in states):
        return None

    intervals: List[Tuple[pd.Timestamp, pd.Timestamp]] = []
    undated_days = 0
    for state in states:
        if state["started"] is not True:
            continue
        if state["days"] is None:
            return None
        if state["interval"] is not None:
            intervals.append(state["interval"])
        else:
            undated_days += state["days"]

    # Union of intervals (inclusive)
    intervals.sort()
    total_days = 0
    current_start: Optional[pd.Timestamp] = None
    current_end: Optional[pd.Timestamp] = None
    for start, end in intervals:
        if current_end is None or start > current_end + pd.Timedelta(days=1):
            if current_start is not None and current_end is not None:
                total_days += (current_end - current_start).days + 1
            current_start, current_end = start, end
        elif end > current_end:
            current_end = end
    if current_start is not None and current_end is not None:
        total_days += (current_end - current_start).days + 1

    return total_days + undated_days






def supplied_days_by_record(
    dated_records: List[Tuple[int, pd.Timestamp, pd.Timestamp]],
) -> Dict[int, int]:
    """
    Number of days each record supplies the dose of a drug, when several records
    of the same drug overlap. The most recently started record supersedes earlier
    ones on overlapping days (records do not add up).

    Args:
        dated_records: (record key, start, end) with inclusive intervals, already
            ordered by start date (later records supersede earlier ones).

    Returns:
        Dict[int, int]: record key -> number of days it supplies the dose.
    """
    if not dated_records:
        return {}
    origin = min(start for _, start, _ in dated_records)
    n_days = max((end - origin).days for _, _, end in dated_records) + 1
    supplier = np.full(n_days, -1, dtype=np.int64)
    for key, start, end in dated_records:
        supplier[(start - origin).days : (end - origin).days + 1] = key
    keys, counts = np.unique(supplier[supplier >= 0], return_counts=True)
    return {int(key): int(count) for key, count in zip(keys, counts)}


def compute_dose_measures(
    class_df: pd.DataFrame,
    states: List[Dict[str, Any]],
    factor_fn: DoseFactorFn,
    current: Optional[int],
    inconclusive_at_date: bool,
    inconclusive_before: bool,
) -> Dict[str, Optional[float]]:
    """
    Cumulative and visit (target date) equivalent doses for a medication class.

    Records of the same drug (med_id) supersede each other: on days where several
    records of one drug overlap (e.g. a dose change entered as a new record), the
    most recently started record supplies the dose. Different drugs add up.
    Undated records (duration only) are added on top.

    Returns:
        Dict[str, Optional[float]]: keys cumulative_prescribed, cumulative_taken,
            prescribed_visit, taken_visit
    """
    cumulative_prescribed: List[Optional[float]] = []
    cumulative_taken: List[Optional[float]] = []
    visit_prescribed: List[Optional[float]] = []
    visit_taken: List[Optional[float]] = []
    any_unknown_start = False
    any_unknown_active = False
    any_unknown_days = False

    # Order by start date so later-started records supersede earlier ones
    order = sorted(
        range(len(states)),
        key=lambda i: (
            pd.Timestamp.min
            if pd.isna(class_df.iloc[i]["start_date"])
            else class_df.iloc[i]["start_date"],
            class_df.iloc[i]["med_idx"],
        ),
    )

    dated_by_drug: Dict[int, List[Tuple[int, pd.Timestamp, pd.Timestamp]]] = {}
    active_by_drug: Dict[int, int] = {}
    daily_doses: Dict[int, Tuple[Optional[float], Optional[float]]] = {}

    for i in order:
        row = class_df.iloc[i]
        state = states[i]
        if state["started"] is None:
            any_unknown_start = True
        if state["active"] is None and state["started"] is not False:
            any_unknown_active = True
        if state["started"] is not True:
            continue

        daily_doses[i] = record_daily_doses(row, factor_fn)
        med_id = int(row["med_id"])

        if state["days"] is None:
            any_unknown_days = True
        elif state["interval"] is not None:
            start, end = state["interval"]
            dated_by_drug.setdefault(med_id, []).append((i, start, end))
        else:
            # Undated record: duration only, no overlap assumed
            prescribed, taken = daily_doses[i]
            days = state["days"]
            cumulative_prescribed.append(None if prescribed is None else prescribed * days)
            cumulative_taken.append(None if taken is None else taken * days)

        if state["active"] is True:
            # Latest-started active record of the drug supplies the visit dose
            active_by_drug[med_id] = i

    for dated_records in dated_by_drug.values():
        for i, days in supplied_days_by_record(dated_records).items():
            prescribed, taken = daily_doses[i]
            cumulative_prescribed.append(None if prescribed is None else prescribed * days)
            cumulative_taken.append(None if taken is None else taken * days)

    for i in active_by_drug.values():
        prescribed, taken = daily_doses[i]
        visit_prescribed.append(prescribed)
        visit_taken.append(taken)

    if inconclusive_before or any_unknown_start or any_unknown_days:
        result_cumulative_prescribed = None
        result_cumulative_taken = None
    else:
        result_cumulative_prescribed = sum_or_none(cumulative_prescribed)
        result_cumulative_taken = sum_or_none(cumulative_taken)

    if current == 0:
        result_visit_prescribed: Optional[float] = 0.0
        result_visit_taken: Optional[float] = 0.0
    elif current is None or inconclusive_at_date or any_unknown_active:
        result_visit_prescribed = None
        result_visit_taken = None
    else:
        result_visit_prescribed = sum_or_none(visit_prescribed)
        result_visit_taken = sum_or_none(visit_taken)

    return {
        "cumulative_prescribed": result_cumulative_prescribed,
        "cumulative_taken": result_cumulative_taken,
        "prescribed_visit": result_visit_prescribed,
        "taken_visit": result_visit_taken,
    }


def compute_measures_at_date(
    medication_df: pd.DataFrame,
    target_date: pd.Timestamp,
    age_reference: Optional[Tuple[float, pd.Timestamp]],
) -> Dict[str, Any]:
    """
    Compute all derived medication measures at the target date.
    """
    measures: Dict[str, Any] = {}

    if medication_df.empty:
        medication_df = pd.DataFrame(
            columns=[
                "med_id",
                "med_name",
                "med_class",
                "source_form",
                "start_date",
                "end_date",
                "stopped_medication",
                "duration_days",
                "med_dosage",
                "med_use",
                "med_frequency_per_month",
                "med_compliance",
            ]
        )

    inconclusive_at_date = date_has_inconclusive_medication(
        medication_df=medication_df, target_date=target_date
    )
    inconclusive_before = has_inconclusive_medication_before(
        medication_df=medication_df, target_date=target_date
    )
    measures["inconclusive_meds"] = inconclusive_at_date

    class_dfs: Dict[str, pd.DataFrame] = {}
    class_states: Dict[str, List[Dict[str, Any]]] = {}
    class_current: Dict[str, Optional[int]] = {}
    for med_class in PSYCHOTROPIC_CLASSES:
        class_df = medication_df[medication_df["med_class"] == med_class]
        states = [record_state(row, target_date) for _, row in class_df.iterrows()]
        class_dfs[med_class] = class_df
        class_states[med_class] = states
        class_current[med_class] = compute_current(
            states=states, inconclusive_at_date=inconclusive_at_date
        )

    # Current use
    for prefix, med_class in CLASS_PREFIXES.items():
        measures[f"{prefix}_current"] = class_current[med_class]

    # Equivalent doses
    for dose_prefix, med_class, factor_fn in DOSE_MEASURES:
        dose_measures = compute_dose_measures(
            class_df=class_dfs[med_class],
            states=class_states[med_class],
            factor_fn=factor_fn,
            current=class_current[med_class],
            inconclusive_at_date=inconclusive_at_date,
            inconclusive_before=inconclusive_before,
        )
        for kind, column in dose_column_names(dose_prefix).items():
            measures[column] = dose_measures[kind]

    # Days and history
    for prefix, med_class in EXPOSURE_CLASSES.items():
        measures[f"{prefix}_days"] = compute_days(
            states=class_states[med_class], inconclusive_before=inconclusive_before
        )
        measures[f"{prefix}_history"] = compute_history(
            states=class_states[med_class],
            current=class_current[med_class],
            inconclusive_before=inconclusive_before,
        )

    # Psychotropic history
    psychotropic_starts: List[Optional[pd.Timestamp]] = []
    any_started = False
    any_unknown_start = False
    for med_class in PSYCHOTROPIC_CLASSES:
        for (_, row), state in zip(
            class_dfs[med_class].iterrows(), class_states[med_class]
        ):
            if state["started"] is True:
                any_started = True
                start = row["start_date"]
                psychotropic_starts.append(None if pd.isna(start) else start)
            elif state["started"] is None:
                any_unknown_start = True

    if any_started:
        ever_prescribed: Optional[int] = 1
    elif any_unknown_start or inconclusive_before:
        ever_prescribed = None
    else:
        ever_prescribed = 0
    measures["ever_prescribed_any_psychotropic"] = ever_prescribed

    age_first: Optional[float] = None
    if (
        ever_prescribed == 1
        and not any_unknown_start
        and all(start is not None for start in psychotropic_starts)
        and age_reference is not None
    ):
        first_start: pd.Timestamp = min(psychotropic_starts)  # type: ignore[type-var]
        age_months, reference_date = age_reference
        age_first = (age_months / 12) + (
            (first_start - reference_date).days / DAYS_PER_YEAR
        )
    measures["age_first_prescribed_any_psychotropic"] = age_first

    return measures


def get_subject_medication_derived(
    config_file: Path, subject_id: str
) -> List[Dict[str, Any]]:
    """
    Compute derived medication measures for a subject at each PSYCHS timepoint.

    Args:
        config_file (Path): Path to the configuration file.
        subject_id (str): Subject ID.

    Returns:
        List[Dict[str, Any]]: One record per timepoint.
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

    try:
        consent_date: Optional[pd.Timestamp] = pd.Timestamp(
            data.get_subject_consent_dates(
                config_file=config_file, subject_id=subject_id
            )
        ).normalize()
    except data.NoSubjectConsentDateException:
        consent_date = None

    age_reference = get_age_reference(
        config_file=config_file,
        subject_id=subject_id,
        consent_date=consent_date,
    )

    for timepoint in TIMEPOINTS:
        interview_date = get_psychs_date(
            config_file=config_file, subject_id=subject_id, timepoint=timepoint
        )

        result: Dict[str, Any] = {
            "subject_id": subject_id,
            "timepoint": timepoint,
            "interview_date": interview_date,
            "days_from_consent": None,
        }

        if interview_date is None:
            result.update({column: None for column in measure_columns})
            subject_results.append(result)
            continue

        if consent_date is not None:
            result["days_from_consent"] = (interview_date - consent_date).days + 1

        try:
            measures = compute_measures_at_date(
                medication_df=medication_df,
                target_date=interview_date,
                age_reference=age_reference,
            )
        except Exception as e:
            logger.error(f"{subject_id}@{timepoint}: Error computing measures: {e}")
            raise e

        result.update(measures)
        subject_results.append(result)

    return subject_results


def process_subject_wrapper(params: Tuple[Path, str]) -> List[Dict[str, Any]]:
    """
    Process a single subject's derived medication measures.
    """
    config_file, subject_id = params
    return get_subject_medication_derived(
        config_file=config_file, subject_id=subject_id
    )


def compile_medication_derived(config_file: Path) -> pd.DataFrame:
    """
    Compute derived medication measures for all subjects.

    Args:
        config_file (Path): Path to the configuration file.

    Returns:
        pd.DataFrame: Derived medication measures.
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

    columns = ["subject_id", "timepoint", "interview_date", "days_from_consent"]
    columns += get_measure_columns()
    derived_df = pd.DataFrame(raw_data, columns=columns)

    int_cols = ["days_from_consent", "ap_days", "bzd_days", "ever_prescribed_any_psychotropic"]
    int_cols += [f"{prefix}_current" for prefix in CLASS_PREFIXES]
    for col in int_cols:
        derived_df[col] = (
            pd.to_numeric(derived_df[col], errors="coerce").round(0).astype("Int64")
        )

    float_cols = ["age_first_prescribed_any_psychotropic"]
    for dose_prefix, _, _ in DOSE_MEASURES:
        float_cols += list(dose_column_names(dose_prefix).values())
    for col in float_cols:
        derived_df[col] = pd.to_numeric(derived_df[col], errors="coerce").astype(
            "Float64"
        )

    derived_df["inconclusive_meds"] = derived_df["inconclusive_meds"].astype("boolean")
    derived_df["interview_date"] = pd.to_datetime(
        derived_df["interview_date"], errors="coerce"
    )

    derived_df = derived_df.sort_values(by=["subject_id", "timepoint"])
    derived_df = derived_df.convert_dtypes()

    return derived_df


def update_medication_derived(config_file: Path) -> None:
    """
    Compute derived medication measures and overwrite the
    forms_derived.medication_derived table.
    """
    derived_df = compile_medication_derived(config_file=config_file)

    logger.info(f"Number of medication derived records: {len(derived_df)}")
    logger.info(
        "Overwriting the medication_derived table in the database with the new data."
    )
    db.df_to_table(
        config_file=config_file,
        df=derived_df,
        table_name="medication_derived",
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

    logger.info("Computing derived medication measures...")
    update_medication_derived(config_file=config_file)
    logger.info("Done!")
