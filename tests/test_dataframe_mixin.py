"""Coverage for DataFrameMixin (the pandas conversion surface).

Pure transformation logic — exercised with plain dicts/lists/objects so it
needs no HTTP client. Skipped when pandas is not installed.
"""

from datetime import datetime
from types import SimpleNamespace

import pytest

pd = pytest.importorskip("pandas")

import structlog  # noqa: E402

from dataquery.core import _mixins as mixins_mod  # noqa: E402
from dataquery.core._mixins import DataFrameMixin  # noqa: E402
from dataquery.types.models import Attribute, FileInfo, Group, Instrument  # noqa: E402


class _DF(DataFrameMixin):
    def __init__(self):
        self.logger = structlog.get_logger("test")


@pytest.fixture
def df():
    return _DF()


# --------------------------------------------------------------------------- #
# to_dataframe — shapes
# --------------------------------------------------------------------------- #
def test_list_of_dicts(df):
    out = df.to_dataframe([{"a": 1, "b": "x"}, {"a": 2, "b": "y"}])
    assert len(out) == 2
    assert "a" in out.columns and "b" in out.columns


def test_none_returns_empty(df):
    out = df.to_dataframe(None)
    assert out.empty


def test_primitive_wrapped_in_value_column(df):
    out = df.to_dataframe(42)
    assert list(out["value"]) == [42]


def test_nested_dict_is_flattened(df):
    out = df.to_dataframe([{"id": 1, "attributes": {"price": 10, "vol": 5}}])
    assert "attributes_price" in out.columns
    assert "attributes_vol" in out.columns


def test_nested_list_of_dicts_is_indexed(df):
    out = df.to_dataframe([{"id": 1, "items": [{"k": "a"}, {"k": "b"}]}])
    assert "items_0_k" in out.columns
    assert "items_1_k" in out.columns


def test_list_of_primitives_is_stringified(df):
    out = df.to_dataframe([{"id": 1, "tags": ["x", "y"]}])
    assert out.loc[0, "tags"] == str(["x", "y"])


def test_empty_list_returns_empty(df):
    assert df.to_dataframe([]).empty


# --------------------------------------------------------------------------- #
# metadata + column hints + custom transforms
# --------------------------------------------------------------------------- #
def test_metadata_columns_dropped_by_default(df):
    out = df.to_dataframe([{"_meta": 1, "a": 2}])
    assert "_meta" not in out.columns and "a" in out.columns


def test_metadata_columns_kept_when_requested(df):
    out = df.to_dataframe([{"_meta": 1, "a": 2}], include_metadata=True)
    assert "_meta" in out.columns


def test_date_columns_coerced(df):
    out = df.to_dataframe([{"date": "2024-01-15"}], date_columns=["date"])
    assert pd.api.types.is_datetime64_any_dtype(out["date"])


def test_numeric_columns_coerced(df):
    out = df.to_dataframe([{"val": "10"}, {"val": "20"}], numeric_columns=["val"])
    assert pd.api.types.is_numeric_dtype(out["val"])


def test_custom_transformation_applied(df):
    out = df.to_dataframe([{"a": 1}, {"a": 2}], custom_transformations={"a": lambda x: x * 10})
    assert list(out["a"]) == [10, 20]


def test_custom_transformation_failure_is_swallowed(df):
    def boom(_):
        raise ValueError("nope")

    # Should log + continue, not raise.
    out = df.to_dataframe([{"a": 1}], custom_transformations={"a": boom})
    assert "a" in out.columns


# --------------------------------------------------------------------------- #
# auto-conversion by column-name hint
# --------------------------------------------------------------------------- #
def test_auto_convert_date_hint(df):
    out = df.to_dataframe([{"created": "2024-01-15"}, {"created": "2024-01-16"}])
    assert pd.api.types.is_datetime64_any_dtype(out["created"])


def test_auto_convert_numeric_hint(df):
    out = df.to_dataframe([{"price": "10"}, {"price": "20"}, {"price": "30"}])
    assert pd.api.types.is_numeric_dtype(out["price"])


# --------------------------------------------------------------------------- #
# _convert_value
# --------------------------------------------------------------------------- #
def test_convert_value_datetime_isoformat(df):
    dt = datetime(2024, 1, 15, 10, 30)
    assert df._convert_value(dt) == dt.isoformat()


def test_convert_value_object_with_dict(df):
    obj = SimpleNamespace(x=1)
    assert "x" in df._convert_value(obj)


def test_convert_value_passthrough(df):
    assert df._convert_value(7) == 7
    assert df._convert_value(None) is None


# --------------------------------------------------------------------------- #
# typed convenience wrappers
# --------------------------------------------------------------------------- #
def test_groups_to_dataframe_unwraps_container(df):
    container = SimpleNamespace(groups=[{"group_id": "g1", "group_name": "One"}])
    out = df.groups_to_dataframe(container)
    assert len(out) == 1 and "group_id" in out.columns


def test_instruments_to_dataframe_unwraps_container(df):
    container = SimpleNamespace(instruments=[{"id": "AAPL", "name": "Apple"}])
    out = df.instruments_to_dataframe(container)
    assert len(out) == 1


def test_time_series_to_dataframe_reads_data_attr(df):
    ts = SimpleNamespace(data=[{"date": "2024-01-15", "value": "10"}])
    out = df.time_series_to_dataframe(ts)
    assert len(out) == 1
    assert pd.api.types.is_datetime64_any_dtype(out["date"])
    assert pd.api.types.is_numeric_dtype(out["value"])


def _nested_ts_response():
    return {
        "instruments": [
            {
                "instrument-id": "I1",
                "instrument-name": "Bond A",
                "instrument-cusip": "C1",
                "group": {"group-id": "G1", "group-name": "Govt"},
                "attributes": [
                    {
                        "attribute-id": "TR",
                        "attribute-name": "Total Return",
                        "expression": "DB(...)",
                        "label": "lbl",
                        "last-published": "20240117",
                        "time-series": [["20240115", 10.5], ["20240116", 11.0], ["20240117", None]],
                    }
                ],
            }
        ]
    }


def test_time_series_nested_response_is_tidy(df):
    out = df.time_series_to_dataframe(_nested_ts_response())
    # One row per observation, in the canonical column order.
    assert list(out.columns) == DataFrameMixin._TS_CORE_COLUMNS
    assert len(out) == 3
    assert pd.api.types.is_datetime64_any_dtype(out["date"])
    assert pd.api.types.is_numeric_dtype(out["value"])
    # Identifiers are broadcast across every observation of the attribute.
    assert set(out["instrument_id"]) == {"I1"}
    assert set(out["attribute_id"]) == {"TR"}
    # Missing observation becomes NaN rather than being dropped.
    assert out["value"].isna().sum() == 1


def test_time_series_include_metadata_adds_columns(df):
    out = df.time_series_to_dataframe(_nested_ts_response(), include_metadata=True)
    for col in ("instrument_cusip", "group_id", "group_name", "last_published"):
        assert col in out.columns
    assert set(out["group_id"]) == {"G1"}


def test_time_series_empty_returns_typed_columns(df):
    out = df.time_series_to_dataframe({"instruments": []})
    assert len(out) == 0
    assert list(out.columns) == DataFrameMixin._TS_CORE_COLUMNS


@pytest.mark.parametrize("ids", [["0007", "7"], ["0007", "7", "ABC"], ["0007", "7", "ABC", "3"]])
def test_files_to_dataframe_preserves_file_group_ids(df, ids):
    files = [FileInfo(file_group_id=value) for value in ids]
    assert df.files_to_dataframe(files)["file_group_id"].tolist() == ids


def test_files_to_dataframe_preserves_raw_ids_and_missing_values(df):
    rows = [{"file-group-id": value, "file_size": "100"} for value in ["0007", "7", "3", None]]
    out = df.files_to_dataframe(rows)
    assert out["file-group-id"].iloc[:3].tolist() == ["0007", "7", "3"]
    assert pd.isna(out["file-group-id"].iloc[3])
    assert out["file_size"].tolist() == [100] * 4


def test_catalog_models_preserve_string_ids(df):
    ids = ["0007", "7", "ABC", "3"]
    groups = [Group(group_id=value) for value in ids]
    instruments = [Instrument(item=i, instrument_id=value, instrument_name="Test") for i, value in enumerate(ids)]
    attributes = [Attribute(attribute_id=value) for value in ids]

    assert df.groups_to_dataframe(groups)["group_id"].tolist() == ids
    assert df.instruments_to_dataframe(instruments)["instrument_id"].tolist() == ids
    assert df.to_dataframe(attributes)["attribute_id"].tolist() == ids


def test_file_schema_preserves_column_ids(df):
    ids = ["0007", "7", "ABC", "3"]
    file = FileInfo.model_validate(
        {"schema": [{"columnId": value, "columnName": f"field_{value}", "dataType": "string"} for value in ids]}
    )

    assert df.to_dataframe(file.file_schema)["column_id"].tolist() == ids


@pytest.mark.parametrize("alias", ["group-id", "instrument-id", "attribute-id", "columnId"])
def test_catalog_aliases_preserve_string_ids_unless_explicitly_numeric(df, alias):
    rows = [{alias: "0007"}, {alias: "7"}]
    assert df.to_dataframe(rows)[alias].tolist() == ["0007", "7"]
    assert df.to_dataframe(rows, numeric_columns=[alias])[alias].tolist() == [7, 7]


def test_to_dataframe_allows_explicit_numeric_file_group_ids(df):
    rows = [{"file_group_id": "0007", "other_file_group_id": "0042"}]
    out = df.to_dataframe(rows, numeric_columns=["file_group_id"])
    assert out["file_group_id"].tolist() == [7]
    assert out["other_file_group_id"].tolist() == [42]


def test_files_to_dataframe_unwraps_container(df):
    container = SimpleNamespace(file_group_ids=[{"file_group_id": "f1", "file_size": "100"}])
    out = df.files_to_dataframe(container)
    assert len(out) == 1
    assert pd.api.types.is_numeric_dtype(out["file_size"])


# --------------------------------------------------------------------------- #
# pandas-missing guard
# --------------------------------------------------------------------------- #
def test_to_dataframe_requires_pandas(df, monkeypatch):
    monkeypatch.setattr(mixins_mod, "HAS_PANDAS", False)
    with pytest.raises(ImportError, match="pandas is required"):
        df.to_dataframe([{"a": 1}])
