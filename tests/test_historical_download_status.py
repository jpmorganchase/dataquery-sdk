from unittest.mock import AsyncMock

import pytest

from dataquery import DataQuery
from dataquery.types.models import OperationReport


@pytest.mark.asyncio
@pytest.mark.parametrize("successful_month", [False, True])
async def test_historical_download_propagates_monthly_error(base_client_config, monkeypatch, tmp_path, successful_month):
    failed_month = OperationReport(
        operation="group_download",
        status="error",
        error="No available files",
        counts={"total_files": 0, "successful_downloads": 0, "failed_downloads": 0},
    )
    monthly_reports = [failed_month]
    if successful_month:
        monthly_reports.insert(
            0,
            OperationReport(
                operation="group_download",
                status="success",
                counts={"total_files": 1, "successful_downloads": 1, "failed_downloads": 0},
            ),
        )

    dq = DataQuery(base_client_config)
    monkeypatch.setattr(dq, "run_group_download_async", AsyncMock(side_effect=monthly_reports))

    report = await dq.download_historical_async(
        "G",
        "20250101",
        "20250228" if successful_month else "20250131",
        destination_dir=tmp_path,
        chunk_delay=0,
    )

    assert report.status == ("partial" if successful_month else "error")
    assert report.details["chunks_with_errors"] == ["20250201-20250228" if successful_month else "20250101-20250131"]
    assert report.data[-1]["report"]["error"] == "No available files"
    assert report.counts["failed_downloads"] == 0
