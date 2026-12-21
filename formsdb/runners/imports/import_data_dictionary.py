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


def clean_data_dictionary(data_dictionary: pd.DataFrame) -> pd.DataFrame:
    """
    Strip HTML markup from the label-like columns of a REDCap data dictionary.

    Logic columns (branching_logic, field_annotation) and calc/sql formulas
    are left untouched so their operators survive.

    Args:
        data_dictionary (pd.DataFrame): REDCap metadata export

    Returns:
        pd.DataFrame: cleaned copy
    """
    df = data_dictionary.copy()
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

    # Remove HTML tags from label columns only (keeps branching logic intact)
    data_dictionary = clean_data_dictionary(data_dictionary)

    db.df_to_table(
        config_file=config_file,
        df=data_dictionary,
        schema="forms",
        table_name="data_dictionary",
        if_exists="replace",
    )

    logger.info("Data dictionary imported successfully")
