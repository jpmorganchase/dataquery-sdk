import csv
import io
from unittest.mock import AsyncMock, MagicMock

import pytest

from dataquery import cli
from dataquery.export import export_grid_csv
from dataquery.types.models import GridDataResponse


@pytest.mark.parametrize("as_model", [False, True])
@pytest.mark.parametrize("to_stdout", [False, True])
def test_grid_csv_retains_distinct_series_and_record_expressions(tmp_path, as_model, to_stdout):
    payload = {
        "series": [
            {"expr": "A", "records": [{"expression": "x", "price": 1}]},
            {"expr": "B", "records": [{"expression": "x", "price": 2}]},
            {
                "expr": "C",
                "records": [{"record_expression": "existing", "record_expression_2": "also existing"}],
            },
        ]
    }
    response = GridDataResponse.model_validate(payload) if as_model else payload
    destination = "-" if to_stdout else str(tmp_path / "data.csv")
    result = export_grid_csv(response, destination)
    content = result["content"] if to_stdout else (tmp_path / "data.csv").read_text()
    reader = csv.DictReader(io.StringIO(content))
    rows = list(reader)
    assert result["rows"] == 3
    assert reader.fieldnames == [
        "expression",
        "record_expression_3",
        "price",
        "record_expression",
        "record_expression_2",
    ]
    assert [row["expression"] for row in rows] == ["A", "B", "C"]
    assert [row["record_expression_3"] for row in rows] == ["x", "x", ""]
    assert rows[2]["record_expression"] == "existing"
    assert rows[2]["record_expression_2"] == "also existing"
    assert payload["series"][0]["records"][0]["expression"] == "x"


def test_grid_csv_keeps_existing_noncollision_columns():
    payload = {"series": [{"expr": "A", "records": [{"price": 1, "record_expression": "ordinary"}]}]}
    content = export_grid_csv(payload, "-")["content"]
    assert list(csv.reader(io.StringIO(content))) == [
        ["expression", "price", "record_expression"],
        ["A", "1", "ordinary"],
    ]


@pytest.mark.asyncio
async def test_grid_data_cli_file_preserves_series_identity(monkeypatch, tmp_path):
    payload = {
        "series": [{"expr": "A", "records": [{"expression": "x"}]}, {"expr": "B", "records": [{"expression": "x"}]}]
    }
    fake_dq = MagicMock()
    fake_dq.__aenter__ = AsyncMock(return_value=fake_dq)
    fake_dq.__aexit__ = AsyncMock(return_value=None)
    fake_dq.get_grid_data_async = AsyncMock(return_value=GridDataResponse.model_validate(payload))
    monkeypatch.setattr(cli, "DataQuery", MagicMock(return_value=fake_dq))
    dest = tmp_path / "grid.csv"
    args = cli.create_parser().parse_args(["grid-data", "--expr", "A", "--output-csv", str(dest)])
    assert await cli.cmd_grid_data(args) == 0
    assert list(csv.reader(io.StringIO(dest.read_text()))) == [
        ["expression", "record_expression"],
        ["A", "x"],
        ["B", "x"],
    ]
