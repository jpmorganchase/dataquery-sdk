"""A temporary file of an unfinished download must not count as downloaded."""

from dataquery.download.utils import file_exists_locally


def test_leftover_part_file_is_not_an_existing_download(tmp_path):
    (tmp_path / "JPM_X_20260101.csv.part").write_bytes(b"partial")
    assert not file_exists_locally(tmp_path, "JPM_X", "20260101")


def test_finished_download_is_found_next_to_a_leftover_part_file(tmp_path):
    (tmp_path / "JPM_X_20260101.csv.part").write_bytes(b"partial")
    (tmp_path / "JPM_X_20260101.csv").write_bytes(b"complete")
    assert file_exists_locally(tmp_path, "JPM_X", "20260101")
