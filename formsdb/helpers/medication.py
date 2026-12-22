"""
Shared helpers for derived medication measures.

Used by:
- formsdb/runners/compute/compute_medication_derived.py
- formsdb/runners/compute/compute_medication_derived_longitudinal.py
"""
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple

import pandas as pd

from formsdb import constants, data

# PSYCHS instrument used to get the evaluation date for each timepoint.
# Variables are tried in order (CHR first, then HC).
PSYCHS_SCREENING_SOURCE: Dict[str, Any] = {
    "form_name": "psychs_p1p8",
    "date_variables": [
        "chrpsychs_scr_interview_date",
        "hcpsychs_scr_interview_date",
    ],
}
PSYCHS_FOLLOWUP_SOURCE: Dict[str, Any] = {
    "form_name": "psychs_p1p8_fu",
    "date_variables": [
        "chrpsychs_fu_interview_date",
        "hcpsychs_fu_interview_date",
    ],
}

# Output prefix -> med_class (as in data.get_all_medication_info)
CLASS_PREFIXES: Dict[str, str] = {
    "ap": "ANTIPSYCHOTIC",
    "ad": "ANTIDEPRESSANT",
    "bzd": "BENZODIAZEPINE",
    "ms": "MOOD STABILIZER",
    "stim": "STIMULANT",
}
PSYCHOTROPIC_CLASSES: List[str] = list(CLASS_PREFIXES.values())

NO_MEDS_ID = 999
# 777: MEDICATION BUT NAME UNKNOWN, 888: NO INFORMATION
INCONCLUSIVE_MED_IDS = [777, 888]

PAST_FORM = "past_pharmaceutical_treatment"

# med_use code: intermittent use (PRN, other non-daily use, depot / LAI)
USE_INTERMITTENT = 2
# Average month length, converts med_frequency_per_month to doses per day
DAYS_PER_MONTH = 365.25 / 12


# (med_id, med_name) -> factor converting 1 mg to equivalent mg
DoseFactorFn = Callable[[int, str], Optional[float]]


def ap_haloperidol_factor(med_id: int, med_name: str) -> Optional[float]:
    """
    Factor converting 1 mg of an antipsychotic to mg haloperidol equivalent,
    using constants.med_idx_drug_equivalent_dose (haloperidol = 50).
    """
    eq_dose = constants.med_idx_drug_equivalent_dose.get(med_id, None)
    if eq_dose is None:
        return None
    return 50 / eq_dose


def ap_haloperidol_leucht_factor(med_id: int, med_name: str) -> Optional[float]:
    """
    Factor converting 1 mg of an antipsychotic to mg haloperidol equivalent,
    using the Leucht table (constants.med_idx_drug_equivalent_dose_leucht).
    """
    return constants.med_idx_drug_equivalent_dose_leucht.get(med_id, None)


def bzd_diazepam_factor(med_id: int, med_name: str) -> Optional[float]:
    """
    Factor converting 1 mg of a benzodiazepine to mg diazepam equivalent,
    using constants.benzodiazepine_diazepam_5mg_drug_equivalent_dose.

    Lookup by name, as in compute_medication_effects.py.
    """
    if med_name is None or pd.isna(med_name):
        return None
    name = str(med_name).split("/")[0].lower()
    name = name.split(" ")[0]
    eq_dose = constants.benzodiazepine_diazepam_5mg_drug_equivalent_dose.get(
        name, None
    )
    if eq_dose is None:
        return None
    return 5 / eq_dose


# Dose measures: (column prefix, med_class, daily equivalent factor function)
DOSE_MEASURES: List[Tuple[str, str, DoseFactorFn]] = [
    ("ap_hal_eq_mg", "ANTIPSYCHOTIC", ap_haloperidol_factor),
    ("ap_hal_eq_mg_leucht", "ANTIPSYCHOTIC", ap_haloperidol_leucht_factor),
    ("bzd_eq_mg", "BENZODIAZEPINE", bzd_diazepam_factor),
]


# Check missing codes
def remove_missing_codes(value: Any) -> Any:
    """
    Remove missing codes (-9, -3) from the value.
    """
    if value is None:
        return None
    # Check if digit
    try:
        int(value)
    except (TypeError, ValueError):
        return value
    if int(value) in (-9, -3):
        return None
    return value


def parse_date(value: Any) -> Optional[pd.Timestamp]:
    """
    Parse a form date value into a timezone-naive Timestamp normalized to midnight.

    Returns None for missing values, missing codes and 1903 / 1909 placeholder dates.
    """
    value = remove_missing_codes(value)
    if value is None:
        return None
    date = pd.to_datetime(value, errors="coerce")
    if pd.isna(date):
        return None
    if date.tzinfo is not None:
        date = date.tz_localize(None)
    if date.year in (1903, 1909):
        return None
    return date.normalize()


def to_float(value: Any) -> Optional[float]:
    """
    Cast a value to float, treating missing values and missing codes as None.
    """
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    if value in (-9, -3, 99999, 999999):
        return None
    return value


def is_false(value: Any) -> bool:
    """
    True only if value is an explicit False (not None / NA).
    """
    if value is None:
        return False
    try:
        if pd.isna(value):
            return False
    except (TypeError, ValueError):
        pass
    return not bool(value)


def prepare_medication_df(
    medication_df: pd.DataFrame,
    med_info: Dict[int, Dict[str, Any]],
) -> pd.DataFrame:
    """
    Clean up a subject's medication data.

    - Drops med_id 999 (NO MEDS) if other medications are present.
    - Maps med_class / med_name from the data dictionary.
    - Casts dates to timestamps normalized to midnight.
    """
    df = medication_df.copy()
    if df.empty:
        return df

    df["med_id"] = pd.to_numeric(df["med_id"], errors="coerce").astype("Int64")
    df = df[df["med_id"].notna()]

    if (df["med_id"] != NO_MEDS_ID).any():
        df = df[df["med_id"] != NO_MEDS_ID]

    def map_info(row: pd.Series, key: str) -> Any:
        info = med_info.get(int(row["med_id"]), None)
        if info is None:
            return row[key]
        return info[key]

    df["med_class"] = df.apply(lambda row: map_info(row, "med_class"), axis=1)
    df["med_name"] = df.apply(lambda row: map_info(row, "med_name"), axis=1)

    for col in ["start_date", "end_date"]:
        df[col] = pd.to_datetime(df[col], errors="coerce").dt.normalize()

    return df.reset_index(drop=True)


def date_has_inconclusive_medication(
    medication_df: pd.DataFrame, target_date: pd.Timestamp
) -> bool:
    """
    Check if an inconclusive medication (777 / 888) covers the target date.

    Missing start date is treated as covering the target date.
    Missing end date is treated as open-ended.
    """
    med_records = medication_df[medication_df["med_id"].isin(INCONCLUSIVE_MED_IDS)]

    for _, row in med_records.iterrows():
        start_date = row["start_date"]
        end_date = row["end_date"]

        if pd.isna(start_date):
            return True
        if pd.isna(end_date):
            end_date = pd.Timestamp.max
        if start_date <= target_date <= end_date:
            return True

    return False


def has_inconclusive_medication_before(
    medication_df: pd.DataFrame, target_date: pd.Timestamp
) -> bool:
    """
    Check if an inconclusive medication (777 / 888) started on or before the
    target date (or has an unknown start date).
    """
    med_records = medication_df[medication_df["med_id"].isin(INCONCLUSIVE_MED_IDS)]
    if med_records.empty:
        return False
    starts = med_records["start_date"]
    return bool((starts.isna() | (starts <= target_date)).any())


def effective_daily_dose(row: pd.Series) -> Tuple[Optional[float], Optional[float]]:
    """
    Average daily dose (mg of the drug) for a record, and the compliance (%) to
    apply to it for the dose taken: (daily_mg, compliance).

    - Daily use (or use missing): med_dosage is the total daily dose.
    - Intermittent use: med_dosage is the dose per intake (REDCap: "Prescribed PRN
      Unit Dose") and med_frequency_per_month the average number of doses taken per
      month. The frequency already describes what was taken, so compliance is 100.
      The daily dose is None if the frequency is missing.
    """
    dosage = to_float(row["med_dosage"])
    if to_float(row["med_use"]) != USE_INTERMITTENT:
        return dosage, to_float(row["med_compliance"])

    frequency = to_float(row["med_frequency_per_month"])
    if dosage is None or frequency is None:
        return None, 100.0
    return dosage * frequency / DAYS_PER_MONTH, 100.0


def record_daily_doses(
    row: pd.Series, factor_fn: DoseFactorFn
) -> Tuple[Optional[float], Optional[float]]:
    """
    Daily equivalent dose for a record: (prescribed, compliance-corrected taken).

    See effective_daily_dose for how intermittent / PRN use is handled.
    """
    dosage, compliance = effective_daily_dose(row)
    if dosage is None:
        return None, None
    factor = factor_fn(int(row["med_id"]), row["med_name"])
    if factor is None:
        return None, None

    prescribed = dosage * factor

    if compliance is None:
        taken = None
    else:
        taken = prescribed * (compliance / 100)

    return prescribed, taken


def sum_or_none(values: List[Optional[float]]) -> Optional[float]:
    """
    Sum values, or None if any value is None.
    """
    if any(value is None for value in values):
        return None
    return float(sum(values))  # type: ignore[arg-type]


def get_psychs_date_source(timepoint: str) -> Dict[str, Any]:
    """
    Get the PSYCHS form and date variables for a timepoint.

    Screening uses psychs_p1p8, all other timepoints (baseline, month_X, ...)
    use psychs_p1p8_fu.
    """
    if timepoint == "screening":
        return PSYCHS_SCREENING_SOURCE
    return PSYCHS_FOLLOWUP_SOURCE


def get_psychs_date(
    config_file: Path, subject_id: str, timepoint: str
) -> Optional[pd.Timestamp]:
    """
    Get the PSYCHS interview date for a subject at a timepoint.

    Args:
        config_file (Path): Path to the configuration file.
        subject_id (str): Subject ID.
        timepoint (str): Timepoint (e.g. screening, baseline, month_2).

    Returns:
        Optional[pd.Timestamp]: The interview date (midnight), or None if not available.
    """
    source = get_psychs_date_source(timepoint)
    for date_variable in source["date_variables"]:
        value = data.get_variable(
            config_file=config_file,
            subject_id=subject_id,
            form_name=source["form_name"],
            event_name=timepoint,
            variable_name=date_variable,
        )
        date = parse_date(value)
        if date is not None:
            return date
    return None
