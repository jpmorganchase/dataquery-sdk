"""Grid CSV column handling."""

import csv
import io

import pytest

from dataquery.export import export_grid_csv
from dataquery.types.models import GridDataResponse


@pytest.mark.parametrize("as_model", [False, True])
def test_grid_csv_preserves_series_and_record_expressions(tmp_path, as_model):
    payload = {
        "series": [
            {"expr": "A", "records": [{"expression": "x", "value": 0}]},
            {"expr": "B", "records": [{"expression": "x", "record_expression": "other"}]},
        ]
    }
    response = GridDataResponse(**payload) if as_model else payload
    content = export_grid_csv(response, "-")["content"]
    output = tmp_path / "grid.csv"
    export_grid_csv(response, str(output))
    assert output.read_bytes() == content.encode()
    rows = list(csv.DictReader(io.StringIO(content)))
    assert [row["expression"] for row in rows] == ["A", "B"]
    assert [row["record_expression_2"] for row in rows] == ["x", "x"]
    assert rows[1]["record_expression"] == "other"
    assert rows[0]["value"] == "0"
    assert payload["series"][0]["records"][0]["expression"] == "x"


def test_grid_csv_preserves_existing_column_order():
    payload = {"series": [{"expr": "A", "records": [{"z": 1}, {"a": 2}]}]}
    assert export_grid_csv(payload, "-")["content"] == "expression,z,a\r\nA,1,\r\nA,,2\r\n"
