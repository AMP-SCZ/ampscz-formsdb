#!/usr/bin/env python
"""
Import Data Dictionary into Postgres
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
import re

import pandas as pd
from rich.logging import RichHandler

from formsdb.helpers import db, utils

MODULE_NAME = "formsdb.runners.imports.import_data_dictionary"

console = utils.get_console()

logger = logging.getLogger(MODULE_NAME)
logargs = {
    "level": logging.DEBUG,
    # "format": "%(asctime)s - %(process)d - %(name)s - %(levelname)s - %(message)s",
    "format": "%(message)s",
    "handlers": [RichHandler(rich_tracebacks=True)],
}
logging.basicConfig(**logargs)


# Matches real HTML tags only: "<" (optionally "/") immediately followed by a
# letter, e.g. <b>, </span>, <br/>, <div class="x">.
#
# The previous pattern, r"<[^>]*>", also matched REDCap logic operators and
# destroyed branching logic / calc formulas:
#   "[a] <> ''"             -> "[a] ''"      ("<>" is an "empty tag")
#   "[a] < 5 and [b] > 3"   -> "[a]  3"      (everything between < and > removed)
# REDCap operands never start with a letter right after "<" (they are "[var]",
# numbers, quotes, "=" or "("), so requiring a letter keeps them intact.
HTML_TAG_RE = re.compile(r"</?[A-Za-z][A-Za-z0-9]*(?:\s[^<>]*)?/?>")

# Free-text columns that may contain HTML markup from the REDCap designer.
# Never strip branching_logic or field_annotation: they are logic, not markup.
LABEL_COLUMNS = ["section_header", "field_label", "field_note"]
CHOICES_COLUMN = "select_choices_or_calculations"
# For these field types CHOICES_COLUMN holds a formula / SQL, not choice labels.
NON_CHOICE_TYPES = {"calc", "sql"}


def remove_html_tags(input_string: str) -> str:
    """
    Remove HTML tags from a string, leaving comparison operators intact.

    Args:
        input_string (str): string with HTML tags

    Returns:
        str: string without HTML tags

    >>> remove_html_tags("<b>Bold</b> text")
    'Bold text'
    >>> remove_html_tags("[a] <> '' and [b] < 5 and [c] > 3")
    "[a] <> '' and [b] < 5 and [c] > 3"
    """
    if isinstance(input_string, str):
        clean_text = HTML_TAG_RE.sub("", input_string)
    else:
        clean_text = input_string
    return clean_text


# Spreadsheet "formula guard": Excel / Google Sheets prefix cells that start
# with = + - @ with an apostrophe so they are not evaluated as formulas.
# REDCap itself stores e.g. "-1, Screening | ...", so the "'" is an artifact
# of the export passing through a spreadsheet (seen on choice lists, e.g.
# "'-1, Screening", text_validation_min "'-3", and an action tag "'@...").
FORMULA_GUARD_RE = re.compile(r"^'(?=[=+\-@])")
# Branching logic may legitimately start with a quoted string literal.
FORMULA_GUARD_SKIP_COLUMNS = {"branching_logic"}


def strip_formula_guard(value):
    """
    Remove one leading spreadsheet formula-guard apostrophe.

    >>> strip_formula_guard("'-1, Screening | 0, Baseline")
    '-1, Screening | 0, Baseline'
    >>> strip_formula_guard("'@HIDDEN")
    '@HIDDEN'
    >>> strip_formula_guard("It's fine")
    "It's fine"
    >>> strip_formula_guard("'quoted'")
    "'quoted'"
    """
    if isinstance(value, str):
        return FORMULA_GUARD_RE.sub("", value)
    return value


def clean_data_dictionary(data_dictionary: pd.DataFrame) -> pd.DataFrame:
    """
    Clean a REDCap data dictionary export:

    1. Remove spreadsheet formula-guard apostrophes (all columns except
       branching_logic).
    2. Strip HTML markup from the label-like columns. Logic columns
       (branching_logic, field_annotation) and calc/sql formulas are left
       untouched so their operators survive.

    Args:
        data_dictionary (pd.DataFrame): REDCap metadata export

    Returns:
        pd.DataFrame: cleaned copy
    """
    df = data_dictionary.copy()

    guard_counts = {}
    for col in df.columns:
        # No dtype check: pandas 3 reads text as "str" dtype (not object), and
        # strip_formula_guard already leaves non-string values unchanged.
        if col in FORMULA_GUARD_SKIP_COLUMNS:
            continue
        has_guard = df[col].apply(
            lambda v: isinstance(v, str) and FORMULA_GUARD_RE.match(v) is not None
        )
        if has_guard.any():
            guard_counts[col] = int(has_guard.sum())
            df[col] = df[col].apply(strip_formula_guard)
    logger.info(f"Removed spreadsheet formula-guard apostrophes: {guard_counts or 'none'}")

    for col in LABEL_COLUMNS:
        if col in df.columns:
            df[col] = df[col].apply(remove_html_tags)

    if CHOICES_COLUMN in df.columns:
        if "field_type" in df.columns:
            is_choice = ~df["field_type"].isin(NON_CHOICE_TYPES)
        else:
            is_choice = pd.Series(True, index=df.index)
        df.loc[is_choice, CHOICES_COLUMN] = df.loc[is_choice, CHOICES_COLUMN].apply(
            remove_html_tags
        )
    return df


def add_field_order(data_dictionary: pd.DataFrame) -> pd.DataFrame:
    """
    Record each field's position in the REDCap metadata export.

    The export lists fields in project order (instrument by instrument, in
    form-designer order). Postgres does not keep insertion order on disk
    (rows are placed wherever a page has room, and vacuum reuses free space),
    so the order must be stored explicitly for consumers to `ORDER BY`.

    Args:
        data_dictionary (pd.DataFrame): REDCap metadata export, as read

    Returns:
        pd.DataFrame: copy with a leading 0-based `field_order` column
    """
    df = data_dictionary.reset_index(drop=True)
    df.insert(0, "field_order", range(len(df)))
    return df


def count_form_runs(data_dictionary: pd.DataFrame) -> int:
    """
    Count contiguous runs of form_name. Equals the number of distinct forms
    when the export is in REDCap order (each instrument's fields together).
    """
    forms = data_dictionary["form_name"]
    return int((forms != forms.shift()).sum())


# Adds field_order to an existing table: df_to_table(if_exists="replace")
# TRUNCATEs and appends, which keeps the old column set.
ADD_FIELD_ORDER_COLUMN = """
DO $$
BEGIN
    IF to_regclass('forms.data_dictionary') IS NOT NULL THEN
        ALTER TABLE forms.data_dictionary ADD COLUMN IF NOT EXISTS field_order INTEGER;
    END IF;
END $$;
"""


if __name__ == "__main__":
    console.rule(f"[bold red]{MODULE_NAME}")

    config_file = utils.get_config_file_path()
    console.print(f"Using config file: {config_file}")

    utils.configure_logging(
        config_file=config_file, module_name=MODULE_NAME, logger=logger
    )

    data_params = utils.config(path=config_file, section="data")
    updated_data_dictionary_path = Path(data_params["updated_data_dictionary"])

    logger.info(f"Reading updated data dictionary from {updated_data_dictionary_path}")

    data_dictionary = pd.read_csv(updated_data_dictionary_path)

    # Preserve REDCap field order (row position in the export)
    data_dictionary = add_field_order(data_dictionary)
    n_forms = data_dictionary["form_name"].nunique()
    n_runs = count_form_runs(data_dictionary)
    if n_runs > n_forms:
        logger.warning(
            f"Data dictionary is not grouped by form ({n_runs} runs for {n_forms} forms); "
            "field_order may not match REDCap order"
        )
    else:
        logger.info(f"Data dictionary: {len(data_dictionary)} fields in {n_forms} forms")

    # Remove HTML tags from label columns only (keeps branching logic intact)
    data_dictionary = clean_data_dictionary(data_dictionary)

    db.execute_queries(config_file, [ADD_FIELD_ORDER_COLUMN], silent=True)

    db.df_to_table(
        config_file=config_file,
        df=data_dictionary,
        schema="forms",
        table_name="data_dictionary",
        if_exists="replace",
    )

    logger.info("Data dictionary imported successfully")
