"""Characterize install report transformations using synthetic rows."""

from datetime import date

import pytest

from app.etl.transform import parse_apple_install_dataframe, parse_play_console_install_dataframe


def test_play_console_aliases_grouping_and_overview_filter():
    rows = [
        {"Date": "2026-11-01", "Package": "app", "Country": "ID", "Install Events": "1,000",
         "Uninstall Events": "5", "Current Device Installs": "50", "source_object": "stats/installs/a_overview.csv"},
        {"Date": "2026-11-01", "Package": "app", "Country": "ID", "Install Events": "2",
         "Uninstall Events": "1", "Current Device Installs": "3", "source_object": "stats/installs/b_overview.csv"},
        {"Date": "2026-11-01", "Package": "app", "Country": "ID", "Install Events": "9999",
         "source_object": "stats/installs/detail.csv"},
    ]
    result = parse_play_console_install_dataframe(rows).to_dict("records")
    assert result == [{"date": date(2026, 11, 1), "package_name": "app", "country": "ID",
                       "installers": 1002, "uninstallers": 6, "active_devices": 53}]
    assert parse_play_console_install_dataframe([]).empty
    with pytest.raises(ValueError, match="Missing columns in Play Console report"):
        parse_play_console_install_dataframe([{"Date": "2026-11-01"}])


def test_apple_latest_processing_date_and_unknown_metrics():
    rows = [
        {"Date": "2026-11-01", "_apple_report": "downloads", "_apple_processing_date": "2026-11-02",
         "Download Type": "First-time download", "Counts": "100"},
        {"Date": "2026-11-01", "_apple_report": "downloads", "_apple_processing_date": "2026-11-03",
         "Download Type": "First-time download", "Counts": "3"},
        {"Date": "2026-11-01", "_apple_report": "downloads", "_apple_processing_date": "2026-11-03",
         "Download Type": "Redownload", "Counts": "2"},
    ]
    result = parse_apple_install_dataframe(rows).to_dict("records")
    assert result == [{"date": date(2026, 11, 1), "first_time_downloads": 3, "redownloads": 2,
                       "total_downloads": 5, "deletions": None, "active_devices": None}]
    assert parse_apple_install_dataframe([]).empty
    with pytest.raises(ValueError, match="Missing metadata in Apple analytics payload"):
        parse_apple_install_dataframe([{"Date": "2026-11-01"}])
