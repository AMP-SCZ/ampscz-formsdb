#!/usr/bin/env python
"""
Compile all medication data from different sources into a single table.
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
import math
import multiprocessing
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
from psycopg2.extensions import AsIs, register_adapter
from rich.logging import RichHandler

from formsdb import data
from formsdb.helpers import db, utils, dpdash

# Addresses:
# sqlalchemy.exc.ProgrammingError: (psycopg2.ProgrammingError) can't adapt type 'numpy.int64'
register_adapter(np.int64, AsIs)

MODULE_NAME = "formsdb.runners.compute.medication"

console = utils.get_console()

logger = logging.getLogger(MODULE_NAME)
logargs = {
    "level": logging.DEBUG,
    # "format": "%(asctime)s - %(process)d - %(name)s - %(levelname)s - %(message)s",
    "format": "%(message)s",
    "handlers": [RichHandler(rich_tracebacks=True)],
}
logging.basicConfig(**logargs)


medication_forms: List[str] = [
    "past_pharmaceutical_treatment",
    "current_pharmaceutical_treatment_floating_med_125",
    "current_pharmaceutical_treatment_floating_med_2650",
]

# import_rpms_csvs (formsdb-rust) writes this as LastModifiedDate for current
# pharmaceutical treatment forms with no usable contact date
PHARM_NO_CONTACT_DATE = datetime(2030, 1, 1)

# Answer to "Has the newly started medication already been stopped by [visit] or is
# it still ongoing?" (chrpharm_interm_meds_*). 1 = stopped, 2 = ongoing.
INTERIM_STATUS_ONGOING = 2

# Lifetime AP exposure screen is used to fill durations for antipsychotics in
# past_pharmaceutical_treatment that have no onset / offset dates.
LIFETIME_AP_FORM = "lifetime_ap_exposure_screen"
LIFETIME_AP_MAX_COURSES = 3

# med_id (past_pharmaceutical_treatment) -> chrap code (lifetime_ap_exposure_screen)
# Pericyazine (pcz) and Sulpiride (sul) have no medication code, so are skipped.
LIFETIME_AP_MED_CODES: Dict[int, str] = {
    238: "ams",  # Amisulpride
    305: "app",  # Aripiprazole
    530: "asp",  # Asenapine
    574: "brx",  # Brexpiprazole
    721: "crp",  # Cariprazine
    256: "cpz",  # Chlorpromazine
    69: "clz",  # Clozapine
    403: "dpl",  # Droperidol
    220: "flh",  # Fluphenazine HCL
    122: "hpl",  # Haloperidol
    532: "ilo",  # Iloperidone
    728: "lum",  # Lumateperone
    540: "lur",  # Lurasidone
    201: "olz",  # Olanzapine
    531: "pal",  # Paliperidone
    408: "pim",  # Pimozide
    270: "pph",  # Perphenazine
    235: "qtp",  # Quetiapine Fumarate
    300: "ris",  # Risperidone
    184: "thi",  # Thiothixene
    158: "thz",  # Thioridazine
    244: "tpz",  # Trifluoperazine
    304: "zpd",  # Ziprasidone
}


# Check missing codes
def remove_missing_codes(value: Optional[str]) -> Optional[str]:
    """
    Remove missing codes from the value.

    Recognized missing codes: -9, -3, 99999, 999999
    Replaces missing codes with None.
    (Date missing codes, i.e. any 1903 date, are handled in handle_datetime.)

    Args:
        value (Optional[Union[str, int]]): Value to check.

    Returns:
        Optional[Union[str, int]]: Value without missing codes.
    """
    if value is None:
        return None
    # Check if digit
    try:
        int(value)
    except ValueError:
        return value
    if int(value) in (-9, -3, 99999, 999999):
        return None
    return value


# Cast to datetime
# Reference:
# https://github.com/AMP-SCZ/utility/blob/15a5ef5b49d1e081ee0a549375f78bb26160d958/rpms_to_redcap.py#L55C1-L71C21
def handle_datetime(time_value: str) -> Optional[datetime]:
    """
    Handles different time formats from RPMS.

    This helps standardize the time formats to be used in the exported CSVs.

    Args:
        time_value (str): Time value to handle.

    Returns:
        datetime: Time value in datetime format.
    """
    # Try ISO format first
    try:
        datetime_val = datetime.fromisoformat(time_value)
    except ValueError as e:
        if len(time_value) == 10:
            try:
                # interview_date e.g. 11/30/2022
                datetime_val = datetime.strptime(time_value, "%m/%d/%Y")
            except ValueError:
                # psychs form e.g. 03/03/1903
                datetime_val = datetime.strptime(time_value, "%d/%m/%Y")
        elif len(time_value) > 10:
            # all other forms e.g. 1/05/2022 12:00:00 AM
            datetime_val = datetime.strptime(time_value, "%d/%m/%Y %I:%M:%S %p")
        else:
            raise ValueError(f"Unknown time format: {time_value}") from e

    # 1903 dates are RPMS missing codes (e.g. 03/03/1903). The importer stores
    # dates as ISO strings (e.g. 1903-03-03T03:03:00+00:00), so match on the parsed date.
    if datetime_val.year == 1903:
        return None
    if datetime_val.year == 1909:
        return None

    # Check if time is 09:09 (missing code)
    if datetime_val.hour == 9 and datetime_val.minute == 9:
        # Remove the time part
        datetime_val = datetime_val.replace(hour=0, minute=0, second=0, microsecond=0)

    # Similarly check for 03:03 and 03:33 (missing codes)
    if (datetime_val.hour == 3 and datetime_val.minute == 3) or (
        datetime_val.hour == 3 and datetime_val.minute == 33
    ):
        # Remove the time part
        datetime_val = datetime_val.replace(hour=0, minute=0, second=0, microsecond=0)

    if datetime_val.tzinfo is not None:
        datetime_val = datetime_val.replace(tzinfo=None)

    return datetime_val


def is_from_start(onset: Any) -> bool:
    """
    Check if the onset of a NO MEDS (999) entry says "from the start".

    For NO MEDS, the "not applicable" code (-3, or its date version, any 1903 date)
    is an answer: no medications from the start. For all other medications it is a
    missing date. 1909 / -9 dates are missing for both.

    Args:
        onset (Any): Onset date as entered in the form.

    Returns:
        bool: True if the onset is coded as "from the start".
    """
    if onset is None:
        return False
    try:
        return float(onset) == -3
    except (TypeError, ValueError):
        # Every date format handled by handle_datetime has a 4-digit year
        return "1903" in str(onset)


def to_float(value: Any) -> Optional[float]:
    """
    Cast a form value to float, treating missing codes as None.

    Args:
        value (Any): Value to cast.

    Returns:
        Optional[float]: Value as float, or None if missing / not numeric.
    """
    if value is None or pd.isna(value):
        return None
    try:
        value = float(value)
    except (TypeError, ValueError):
        return None
    if value in (-9, -3, 99999, 999999):
        return None
    return value


def get_interim_status_variable(medication_form: str, med_idx: int) -> str:
    """
    Get the variable that says if a newly noted medication is already stopped or
    still ongoing.

    The two current pharmaceutical treatment forms number it differently:
    - floating_med_125: chrpharm_interm_meds_{N-1} is about medication N
        (medication 1 has no such question)
    - floating_med_2650: chrpharm_interm_meds_{N} is about medication N

    Args:
        medication_form (str): Current pharmaceutical treatment form.
        med_idx (int): Medication index (N).

    Returns:
        str: Variable name.
    """
    if medication_form == "current_pharmaceutical_treatment_floating_med_125":
        return f"chrpharm_interm_meds_{med_idx - 1}"
    return f"chrpharm_interm_meds_{med_idx}"


def get_lifetime_ap_courses(
    config_file: Path, subject_id: str
) -> Dict[str, List[Tuple[int, float, Optional[float]]]]:
    """
    Get the antipsychotic courses listed in the lifetime AP exposure screen.

    Args:
        config_file (Path): Path to the configuration file.
        subject_id (str): Subject ID.

    Returns:
        Dict[str, List[Tuple[int, float, Optional[float]]]]: Map of chrap code
            to a list of (course number, days, dose/day) for courses with a
            usable duration.
    """
    courses: Dict[str, List[Tuple[int, float, Optional[float]]]] = {}

    form_df = data.get_form_by_event(
        subject_id=subject_id,
        form_name=LIFETIME_AP_FORM,
        event_name="screening",
        config_file=config_file,
    )
    if form_df.empty:
        return courses
    form_df = utils.explode_col(df=form_df)

    for code in LIFETIME_AP_MED_CODES.values():
        for course in range(1, LIFETIME_AP_MAX_COURSES + 1):
            days_variable = f"chrap_{code}days{course}"
            dose_variable = f"chrap_{code}dose{course}"
            if days_variable not in form_df.columns:
                continue
            days = to_float(form_df[days_variable].iloc[0])
            if days is None or days <= 0:
                continue
            dose = None
            if dose_variable in form_df.columns:
                dose = to_float(form_df[dose_variable].iloc[0])
            courses.setdefault(code, []).append((course, days, dose))

    return courses


def fill_durations_from_lifetime_ap(
    config_file: Path,
    subject_id: str,
    subject_medication_data: List[Dict[str, Any]],
) -> None:
    """
    Fill duration_days for antipsychotics in past_pharmaceutical_treatment that
    are missing both start and end dates, using the lifetime AP exposure screen.

    Courses are matched to entries by dose. If an entry matches multiple courses,
    their durations are summed (sites often enter several same-dose courses as a
    single past entry). If there is exactly one entry and one course for a
    medication, they are matched without checking dose.

    Updates subject_medication_data in place.

    Args:
        config_file (Path): Path to the configuration file.
        subject_id (str): Subject ID.
        subject_medication_data (List[Dict[str, Any]]): Medication data for the subject.
    """
    entries_by_code: Dict[str, List[Dict[str, Any]]] = {}
    for entry in subject_medication_data:
        if entry["source_form"] != "past_pharmaceutical_treatment":
            continue
        if entry["med_id"] not in LIFETIME_AP_MED_CODES:
            continue
        if entry["start_date"] is not None or entry["end_date"] is not None:
            continue
        code = LIFETIME_AP_MED_CODES[entry["med_id"]]
        entries_by_code.setdefault(code, []).append(entry)

    if len(entries_by_code) == 0:
        return

    ap_courses = get_lifetime_ap_courses(config_file=config_file, subject_id=subject_id)

    for code, entries in entries_by_code.items():
        courses = ap_courses.get(code, [])
        if len(courses) == 0:
            logger.warning(
                f"No usable {LIFETIME_AP_FORM} courses for {code} "
                f"for subject {subject_id}"
            )
            continue

        if len(entries) == 1 and len(courses) == 1:
            entries[0]["duration_days"] = courses[0][1]
            entries[0]["duration_source"] = LIFETIME_AP_FORM
            continue

        matched_courses = set()
        for entry in entries:
            entry_dose = to_float(entry["med_dosage"])
            if entry_dose is None:
                logger.warning(
                    f"Missing dosage for med {entry['med_idx']} ({code}) in "
                    f"past_pharmaceutical_treatment for subject {subject_id}, "
                    f"cannot match to {LIFETIME_AP_FORM} courses"
                )
                continue

            same_dose_entries = [
                other
                for other in entries
                if to_float(other["med_dosage"]) is not None
                and math.isclose(to_float(other["med_dosage"]), entry_dose)  # type: ignore
            ]
            if len(same_dose_entries) > 1:
                logger.warning(
                    f"Multiple past_pharmaceutical_treatment entries for {code} with "
                    f"dosage {entry_dose} for subject {subject_id}, "
                    f"cannot match to {LIFETIME_AP_FORM} courses"
                )
                continue

            entry_courses = [
                (course, days)
                for course, days, dose in courses
                if dose is not None and math.isclose(dose, entry_dose)
            ]
            if len(entry_courses) == 0:
                logger.warning(
                    f"No {LIFETIME_AP_FORM} course for {code} with dosage "
                    f"{entry_dose} for subject {subject_id}"
                )
                continue

            entry["duration_days"] = sum(days for _, days in entry_courses)
            entry["duration_source"] = LIFETIME_AP_FORM
            matched_courses.update(course for course, _ in entry_courses)

        unmatched_courses = [
            course for course, _, _ in courses if course not in matched_courses
        ]
        if len(unmatched_courses) > 0:
            logger.warning(
                f"Unmatched {LIFETIME_AP_FORM} courses {unmatched_courses} for "
                f"{code} for subject {subject_id}"
            )


def get_subject_medication_info(
    config_file: Path, subject_id: str
) -> Tuple[List[Dict[str, Any]], bool]:
    """
    Compile medication data for a subject.

    Args:
        config_file (Path): Path to the configuration file.
        subject_id (str): Subject ID.

    Returns:
        Tuple[List[Dict[str, Any]], bool]: List of medication data for the subject,
            and whether any current pharmaceutical treatment form had no usable
            contact date (PHARM_NO_CONTACT_DATE).
            The medication data contains the following keys:
                - subject_id
                - source_form
                - med_idx
                - med_name
                - med_class
                - med_indication
                - start_date
                - start_date_source
                - end_date (last day taken, inclusive)
                - end_date_source
                - duration_days
                - duration_source
                - med_use
                - med_frequency_per_month
                - med_compliance

    """
    subject_medication_data: List[Dict[str, Any]] = []
    no_contact_date = False

    try:
        subject_consent = data.get_subject_consent_dates(
            subject_id=subject_id, config_file=config_file
        )
    except data.NoSubjectConsentDateException:
        return subject_medication_data, no_contact_date

    for medication_form in medication_forms:
        form_event_name = "floating_forms"
        if medication_form == "past_pharmaceutical_treatment":
            form_event_name = "screening"
        form_df = data.get_form_by_event(
            subject_id=subject_id,
            form_name=medication_form,
            event_name=form_event_name,
            config_file=config_file,
        )

        if form_df.empty:
            # print(f"No data for {medication_form}")
            continue

        form_df = utils.explode_col(
            df=form_df,
        )
        if "current_pharmaceutical_treatment" in medication_form:
            if medication_form == "current_pharmaceutical_treatment_floating_med_125":
                form_modified_date_var = "chrpharm_date_mod"
            elif (
                medication_form == "current_pharmaceutical_treatment_floating_med_2650"
            ):
                form_modified_date_var = "chrpharm_date_mod_2"
            else:
                raise ValueError(f"Unknown medication form: {medication_form}")
        else:
            form_modified_date_var = None

        if form_modified_date_var is not None:
            try:
                form_modified_date = form_df[form_modified_date_var].iloc[0]
            except KeyError:
                logger.warning(
                    f"Missing modified date variable "
                    f"{form_modified_date_var} for "
                    f"{medication_form} for subject "
                    f"{subject_id}"
                )
                form_modified_date = None
            form_modified_date = remove_missing_codes(form_modified_date)
            if form_modified_date is not None:
                form_modified_date = handle_datetime(form_modified_date)
                if form_modified_date == PHARM_NO_CONTACT_DATE:
                    logger.warning(
                        f"No usable contact date for {medication_form} for subject "
                        f"{subject_id}, ongoing medications will have no end date"
                    )
                    form_modified_date = None
                    no_contact_date = True
            else:
                form_modified_date = None
                if medication_form != "past_pharmaceutical_treatment":
                    # Only warn for current forms, past forms do not have a modified date
                    logger.warning(
                        f"Missing modified date for {medication_form} for subject {subject_id}"
                    )
        else:
            form_modified_date = None

        med_idx = 0
        while med_idx < 100:
            stopped_medication = None
            med_idx += 1
            med_name_variable = f"chrpharm_med{med_idx}_name"
            if medication_form == "past_pharmaceutical_treatment":
                med_name_variable = f"{med_name_variable}_past"
            if med_name_variable not in form_df.columns:
                continue
            med_idx_str: str = str(form_df[med_name_variable].iloc[0])
            med_idx_str = med_idx_str.replace(".0", "")
            med_id = int(med_idx_str)
            # if med_name == 999:
            #     continue
            med_info = data.get_medication_info_by_id(
                config_file=config_file, med_id=med_id
            )
            if med_info is None:
                logger.error(f"Medication {med_id} not found in database")
                continue

            # priorotize first dose as start date over onset date for start date,
            # except for med 999, where onset date is prioritized
            first_dose_date_variable = f"chrpharm_firstdose_med{med_idx}"
            onset_date_variable = f"chrpharm_med{med_idx}_onset"
            if medication_form == "past_pharmaceutical_treatment":
                first_dose_date_variable = f"{first_dose_date_variable}_past"
                onset_date_variable = f"{onset_date_variable}_past"

            start_date_variables = [first_dose_date_variable, onset_date_variable]
            if med_id == 999:
                start_date_variables.reverse()

            # start_date_source: "first_dose", "onset" or "from_start" (NO MEDS only:
            # no medications from the start, so there is no start_date)
            start_date = None
            start_date_source = None
            for start_date_variable in start_date_variables:
                if start_date_variable not in form_df.columns:
                    continue
                start_date = form_df[start_date_variable].iloc[0]
                start_date = remove_missing_codes(start_date)
                if start_date is not None:
                    start_date = handle_datetime(start_date)
                if start_date is not None:
                    start_date_source = (
                        "onset"
                        if start_date_variable == onset_date_variable
                        else "first_dose"
                    )
                    break

            if (
                med_id == 999
                and start_date is None
                and onset_date_variable in form_df.columns
                and is_from_start(form_df[onset_date_variable].iloc[0])
            ):
                start_date_source = "from_start"

            # similarly, prioritize offset date over last use date for end date
            last_use_date_variable = f"chrpharm_lastuse_med{med_idx}"
            offset_date_variable = f"chrpharm_med{med_idx}_offset"
            # form_modified_date_variable = "chrpharm_date_mod"
            if medication_form == "past_pharmaceutical_treatment":
                last_use_date_variable = f"{last_use_date_variable}_past"
                offset_date_variable = f"{offset_date_variable}_past"
                # form_modified_date_variable = f"{form_modified_date_variable}_past"

            # end_date_source: "offset" (first day NOT prescribed, converted to the
            # last day taken below), "last_use" (most recent dose) or
            # "last_contact" (ongoing medication, date of last data entry)
            end_date = None
            end_date_source = None
            if offset_date_variable in form_df.columns:
                end_date = form_df[offset_date_variable].iloc[0]
                end_date = remove_missing_codes(end_date)
                if end_date is not None:
                    end_date = handle_datetime(end_date)
                if end_date is not None:
                    end_date_source = "offset"
            if end_date is None and last_use_date_variable in form_df.columns:
                end_date = form_df[last_use_date_variable].iloc[0]
                end_date = remove_missing_codes(end_date)
                if end_date is not None:
                    end_date = handle_datetime(end_date)
                if end_date is not None:
                    end_date_source = "last_use"
            # if end_date is None and form_modified_date_variable in form_df.columns:
            #     end_date = form_df[form_modified_date_variable].iloc[0]
            #     end_date = remove_missing_codes(end_date)
            #     if end_date is not None:
            #         end_date = handle_datetime(end_date)
            else:
                # print(f"Missing end date for med {med_idx}: {subject_id}@{medication_form}")
                pass

            if end_date is not None:
                stopped_medication = True

            med_compliance_variable = f"chrpharm_med{med_idx}_comp"
            med_final_compliance_variable = f"chrpharm_med{med_idx}_comp_2"
            if medication_form == "past_pharmaceutical_treatment":
                med_compliance_variable = f"{med_compliance_variable}_past"
                med_final_compliance_variable = f"{med_final_compliance_variable}_past"

            # Prioritize final compliance over initial compliance
            if med_final_compliance_variable in form_df.columns:
                med_compliance = form_df[med_final_compliance_variable].iloc[0]
            elif med_compliance_variable in form_df.columns:
                med_compliance = form_df[med_compliance_variable].iloc[0]
            else:
                med_compliance = None

            med_use_variable = f"chrpharm_med{med_idx}_use"
            if medication_form == "past_pharmaceutical_treatment":
                med_use_variable = f"{med_use_variable}_past"
            if med_use_variable in form_df.columns:
                med_use = form_df[med_use_variable].iloc[0]
                med_use = remove_missing_codes(med_use)
                if med_use is not None:
                    med_use = int(float(med_use))
            else:
                med_use = None

            dosage_variable = f"chrpharm_med{med_idx}_dosage"
            if medication_form == "past_pharmaceutical_treatment":
                dosage_variable = f"{dosage_variable}_past"
            if dosage_variable in form_df.columns:
                med_dosage = form_df[dosage_variable].iloc[0]
            else:
                med_dosage = None

            if med_dosage is None and med_use == 2:
                dosage_variable = f"chrpharm_med{med_idx}_dosage_2"
                if medication_form == "past_pharmaceutical_treatment":
                    dosage_variable = f"{dosage_variable}_past"
                if dosage_variable in form_df.columns:
                    med_dosage = form_df[dosage_variable].iloc[0]
                else:
                    med_dosage = None

            med_frequency_variable = f"chrpharm_med{med_idx}_frequency"
            if medication_form == "past_pharmaceutical_treatment":
                med_frequency_variable = f"{med_frequency_variable}_past"
            if med_frequency_variable in form_df.columns:
                med_frequency = form_df[med_frequency_variable].iloc[0]
                med_frequency = remove_missing_codes(med_frequency)
                if med_frequency is not None:
                    med_frequency = int(float(med_frequency))
            else:
                med_frequency = None

            med_indication_variable = f"chrpharm_med{med_idx}_indication"
            if medication_form == "past_pharmaceutical_treatment":
                med_indication_variable = f"{med_indication_variable}_past"

            med_indication_str = None
            med_indication = None
            if med_indication_variable in form_df.columns:
                med_indication = form_df[med_indication_variable].iloc[0]
                try:
                    med_indication = int(float(med_indication))
                except (ValueError, TypeError):
                    logger.warning(
                        f"Invalid indication code for med {med_idx} "
                        f"({med_id}) in {medication_form} "
                        f"for subject {subject_id}: "
                        f"{med_indication}"
                    )
                    med_indication = None

                if med_indication is not None:
                    med_indication_str = data.get_dictionary_choice(
                        config_file=config_file,
                        variable_name=med_indication_variable,
                        choice=med_indication,
                    )

            # Free-text indication comment
            med_indication_comment_variable = f"chrpharm_med{med_idx}_other2"
            if medication_form == "past_pharmaceutical_treatment":
                med_indication_comment_variable = (
                    f"{med_indication_comment_variable}_past"
                )

            if med_indication_comment_variable in form_df.columns:
                med_indication_comment = form_df[med_indication_comment_variable].iloc[
                    0
                ]
                med_indication_comment = remove_missing_codes(med_indication_comment)
            else:
                med_indication_comment = None

            med_dosage = remove_missing_codes(med_dosage)
            med_compliance = remove_missing_codes(med_compliance)

            if med_dosage is None:
                med_dosage = pd.NA
            else:
                med_dosage = float(med_dosage)
                if med_dosage < 0:
                    logger.warning(
                        (
                            f"Negative dosage for med {med_idx} "
                            f"({med_id}: {med_dosage}) in "
                            f"{medication_form} for subject "
                            f"{subject_id}"
                        )
                    )
                    med_dosage = pd.NA

            # Check if medication is ongoing
            ongoing = None
            if end_date is not None and end_date.year == 1901:
                # Placeholder for ongoing medication
                ongoing = True
                end_date = None
                end_date_source = None
                stopped_medication = False

            if "current_pharmaceutical_treatment" in medication_form:
                # timpoint_added_variable = f"chrpharm_med{med_idx}_tp"
                # timpoint_added = form_df[timpoint_added_variable].iloc[0]
                # timpoint_added = int(float(timpoint_added))

                # Status when the medication was noted. The monthly questions below only
                # start at the next visit, so this is the only answer for medications
                # noted at the latest visit. Later monthly answers override it.
                interim_status_variable = get_interim_status_variable(
                    medication_form=medication_form, med_idx=med_idx
                )
                if end_date is None and interim_status_variable in form_df.columns:
                    interim_status = to_float(form_df[interim_status_variable].iloc[0])
                    if interim_status == INTERIM_STATUS_ONGOING:
                        ongoing = True

                months = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 18, 24]

                for month in months:
                    ongoing_variable = f"chrpharm_med{med_idx}_mo{month}"
                    if ongoing_variable in form_df.columns:
                        ongoing_variable_value = form_df[ongoing_variable].iloc[0]
                        ongoing_variable_value = int(float(ongoing_variable_value))
                        if ongoing_variable_value == 1:  # continuing
                            ongoing = True
                        elif ongoing_variable_value == 2:  # stopped
                            ongoing = False
                        elif ongoing_variable_value == 3:  # skipped
                            ongoing = None

                if ongoing is True:
                    stopped_medication = False
                    # logger.debug(
                    #     f"Medication {med_idx} "
                    #     f"({med_id}) in "
                    #     f"{medication_form} "
                    #     f"for subject {subject_id} "
                    #     f"is ongoing"
                    # )
                    # end_date = datetime(
                    #     1606, 6, 6
                    # )  # Placeholder for ongoing medication
                    end_date = form_modified_date
                    end_date_source = (
                        "last_contact" if form_modified_date is not None else None
                    )

            # REDCap: "Offset date is NOT the last day prescribed but the first day
            # NOT prescribed". Convert it so end_date is always the last day the
            # medication was taken (inclusive).
            if end_date_source == "offset" and end_date is not None:
                offset_date = end_date
                end_date = offset_date - timedelta(days=1)
                if start_date is not None and offset_date.date() == start_date.date():
                    # Onset == offset: treat as a single day of use
                    end_date = start_date

            if medication_form == "past_pharmaceutical_treatment":
                last_visit_interest = "screening"
            elif end_date is not None:
                last_visit_interest = data.get_closest_timepoint(
                    subject_id=subject_id,
                    date=end_date,
                    config_file=config_file,
                )
            elif start_date is not None:
                last_visit_interest = data.get_closest_timepoint(
                    subject_id=subject_id,
                    date=start_date,
                    config_file=config_file,
                )
            else:
                last_visit_interest = None

            start_days_from_consent = None
            end_days_from_consent = None
            if start_date is not None:
                start_days_from_consent = dpdash.get_days_between_dates(
                    consent_date=subject_consent,
                    event_date=start_date,
                )
                if start_date < subject_consent:
                    start_days_from_consent = -start_days_from_consent
            if end_date is not None:
                end_days_from_consent = dpdash.get_days_between_dates(
                    consent_date=subject_consent,
                    event_date=end_date,
                )
                if end_date < subject_consent:
                    end_days_from_consent = -end_days_from_consent

            if start_date is not None and end_date is not None:
                # end_date is the last day taken, so count both ends. Whole days only:
                # start_date can include the time of the first dose, which would
                # otherwise cut off a day.
                duration_days = (end_date.date() - start_date.date()).days + 1
            else:
                duration_days = None

            raw_data = {
                "subject_id": subject_id,
                "source_form": medication_form,
                "med_idx": med_idx,
                "med_id": med_id,
                "med_name": med_info["med_name"],
                "med_class": med_info["med_class"],
                "med_indication": med_indication_str,
                "med_indication_comment": med_indication_comment,
                "med_dosage": med_dosage,
                "med_use": med_use,
                "med_frequency_per_month": med_frequency,
                "med_compliance": med_compliance,
                "start_date": start_date,
                "start_date_source": start_date_source,
                "end_date": end_date,
                "end_date_source": end_date_source,
                "stopped_medication": stopped_medication,
                "last_visit_interest": last_visit_interest,
                "start_days_from_consent": start_days_from_consent,
                "end_days_from_consent": end_days_from_consent,
                "duration_days": duration_days,
                "duration_source": "dates" if duration_days is not None else None,
            }
            subject_medication_data.append(raw_data)

    # if len(subject_medication_data) == 0:
    #     raw_data = {
    #         "subject_id": subject_id,
    #         "med_idx": 999,
    #         "med_name": "NO MEDS",
    #         "med_class": "SPECIAL CODE"
    #     }
    #     subject_medication_data.append(raw_data)

    fill_durations_from_lifetime_ap(
        config_file=config_file,
        subject_id=subject_id,
        subject_medication_data=subject_medication_data,
    )

    return subject_medication_data, no_contact_date


def process_subject_wrapper(
    params: Tuple[Path, str],
) -> Tuple[List[Dict[str, Any]], bool]:
    """
    A wrapper function to process a subject's medication data.
    """
    config_file, subject_id = params
    return get_subject_medication_info(config_file=config_file, subject_id=subject_id)


def compile_medication_data(config_file: Path) -> pd.DataFrame:
    """
    Retrieve all medication data for all subjects.

    Args:
        config_file (Path): Path to the configuration file.

    Returns:
        pd.DataFrame: DataFrame containing all medication data.
    """
    subject_ids = data.get_all_subjects(config_file=config_file)
    medication_raw_data: List[Dict[str, Any]] = []
    no_contact_date_subjects = 0

    num_processes = 16
    params = [(config_file, subject_id) for subject_id in subject_ids]
    logger.info(f"Using {num_processes} processes")

    with multiprocessing.Pool(processes=int(num_processes)) as pool:
        with utils.get_progress_bar() as progress:
            task = progress.add_task("Processing subjects...", total=len(params))
            for result, no_contact_date in pool.imap_unordered(
                process_subject_wrapper, params
            ):
                medication_raw_data.extend(result)
                no_contact_date_subjects += no_contact_date
                progress.update(task, advance=1)

    logger.info(
        f"Subjects with no usable contact date for current pharmaceutical "
        f"treatment: {no_contact_date_subjects}/{len(subject_ids)}"
    )

    medication_df = pd.DataFrame(medication_raw_data)

    # Cast duration_days, med_use and med_compliance to Optional[int]
    # ValueError: invalid literal for int() with base 10: '2.0'
    # TypeError: cannot safely cast non-equivalent float64 to int64
    medication_df["med_dosage"] = (
        pd.to_numeric(
            medication_df["med_dosage"], errors="coerce"
        )  # Convert valid strings to float
        # .round(0)  # Round to nearest integer (if needed)
        # .astype("Int64")  # Convert to nullable integer
    )
    medication_df["med_use"] = (
        pd.to_numeric(
            medication_df["med_use"], errors="coerce"
        )  # Convert valid strings to float
        .round(0)  # Round to nearest integer (if needed)
        .astype("Int64")  # Convert to nullable integer
    )
    medication_df["med_compliance"] = (
        pd.to_numeric(medication_df["med_compliance"], errors="coerce")
        .round(0)
        .astype("Int64")
    )
    medication_df["duration_days"] = (
        pd.to_numeric(medication_df["duration_days"], errors="coerce")
        .round(0)
        .astype("Int64")
    )

    # Sort by subject_id and start_date
    medication_df = medication_df.sort_values(by=["subject_id", "start_date"])

    return medication_df


def get_medication_output_dir(config_file: Path) -> Path:
    """
    Get the output directory for the medication data.
    """
    output_params = utils.config(config_file, "outputs")

    output_dir = Path(output_params["medications_root"])
    return output_dir


def update_medication_data(
    config_file: Path,
) -> None:
    """
    Compile medication data for all subjects and update the database and CSV files.

    Args:
        config_file (Path): Path to the configuration file.
    """

    medication_df = compile_medication_data(config_file=config_file)

    output_dir = get_medication_output_dir(config_file=config_file)
    output_dir.mkdir(parents=True, exist_ok=True)
    summary_path = output_dir / "medication_summary.csv"

    medication_df.to_csv(summary_path, index=False)
    logger.info(f"Saved medication data to {summary_path}")

    logger.info("Updating medication data in the database...")
    medication_df = medication_df.convert_dtypes()

    db.df_to_table(
        df=medication_df,
        schema="forms_derived",
        table_name="medication_data",
        config_file=config_file,
        if_exists="replace",
    )


if __name__ == "__main__":
    console.rule(f"[bold red]{MODULE_NAME}")

    config_file = utils.get_config_file_path()
    console.print(f"Using config file: {config_file}")

    utils.configure_logging(
        config_file=config_file, module_name=MODULE_NAME, logger=logger
    )

    logger.info("Compiling medication data...")
    update_medication_data(config_file=config_file)

    logger.info("Done!")
