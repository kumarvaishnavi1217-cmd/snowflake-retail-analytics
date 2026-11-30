"""The loader inlines the month into PUT/COPY, so it must reject anything that is not YYYY-MM."""

import pytest

from ingest.snowflake_load import load_month


@pytest.mark.parametrize("bad", ["2011-1", "2011-01'; drop table x; --", "../2011-01", ""])
def test_month_is_validated_before_any_sql(bad, tmp_path):
    with pytest.raises(ValueError, match="bad month"):
        load_month(bad, tmp_path)


def test_month_without_source_file_is_skipped(tmp_path):
    (tmp_path / "manifest.json").write_text('{"months": {}}')
    assert load_month("2012-01", tmp_path)["skipped"]
