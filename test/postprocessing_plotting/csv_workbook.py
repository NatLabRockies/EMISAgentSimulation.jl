# Python reader of the CSV workbooks written by post-processing (postprocessing/src/utils/csv_workbook.jl), for the
# checks in this folder. Each former "<name>.xlsx" workbook is "<name>.csv" (only the default sheet) or a folder
# "<name>/" with one "<sheet>.csv" per sheet and "_sheet_order.csv". read_workbook takes the old ".xlsx" path and returns
# what pd.read_excel returned for it. Moved here unchanged from the Python plotting's viz_utils.py, which the Julia
# rewrite (plotting/src/io.jl read_workbook) replaced.
import csv
import datetime
import os
import re

import pandas as pd
from pandas.errors import EmptyDataError
from pandas.io.parsers import TextParser

_ISO_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2}(:\d{2}(\.\d+)?)?)?$")

def _workbook_base(path):
    return path[:-5] if path.lower().endswith(".xlsx") else path

def workbook_exists(path):
    """os.path.exists for a former .xlsx path: True if its CSV file or folder exists."""
    base = _workbook_base(path)
    return os.path.isdir(base) or os.path.isfile(base + ".csv")

def _workbook_cell(text):
    """A cell as pandas' openpyxl reader returns it: '' if empty, int for integral numbers, float, bool,
    datetime for ISO dates, else the string (NaN/Inf were stored as strings by XLSX.jl)."""
    if text == "":
        return ""
    if text in ("true", "false"):
        return text == "true"
    if text.lower().lstrip("+-") not in ("nan", "inf", "infinity"):
        try:
            f = float(text)
            i = int(f)
            return i if i == f else f
        except ValueError:
            pass
    if _ISO_DATE.match(text):
        return datetime.datetime.fromisoformat(text)
    return text

def _read_workbook_sheet(csv_path, header, index_col):
    with open(csv_path, newline="") as fh:
        rows = list(csv.reader(fh))
    data, last = [], -1
    for r, row in enumerate(rows):
        row = [_workbook_cell(v) for v in row]
        while row and row[-1] == "":
            row.pop()
        if row:
            last = r
        data.append(row)
    data = data[: last + 1]
    if not data:
        return pd.DataFrame()
    width = max(len(row) for row in data)
    data = [row + [""] * (width - len(row)) for row in data]
    try:
        return TextParser(data, header=header, index_col=index_col, skip_blank_lines=False).read()
    except EmptyDataError:
        return pd.DataFrame()

def read_workbook(path, sheet_name=0, header=0, index_col=None):
    """Drop-in for read_workbook(path, sheet_name=..., header=..., index_col=...) on the CSV workbook layout."""
    base = _workbook_base(path)
    if os.path.isdir(base):
        with open(os.path.join(base, "_sheet_order.csv"), newline="") as fh:
            names = [row[0] for row in list(csv.reader(fh))[1:]]
    elif os.path.isfile(base + ".csv"):
        names = ["Sheet1"]
    else:
        raise FileNotFoundError(f"No CSV workbook for {path} ({base}.csv or {base}/)")
    def sheet_path(name):
        return os.path.join(base, name + ".csv") if os.path.isdir(base) else base + ".csv"
    if sheet_name is None:
        return {n: _read_workbook_sheet(sheet_path(n), header, index_col) for n in names}
    name = names[sheet_name] if isinstance(sheet_name, int) else sheet_name
    if name not in names:
        raise ValueError(f"Worksheet named '{name}' not found in {base}")
    return _read_workbook_sheet(sheet_path(name), header, index_col)

