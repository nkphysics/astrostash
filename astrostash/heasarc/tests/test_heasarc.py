from astrostash.heasarc import Heasarc
from astropy import units as u
from astropy.coordinates import SkyCoord
import os
import pathlib as pl
import shutil
import pytest
import pandas as pd


@pytest.fixture
def copy_dir_setup():
    dbroot = "astrostash/heasarc/tests/data"
    db = f"{dbroot}/processed-conflict.db"
    dbcopy = f"{dbroot}/processed-conflict-copy.db"
    shutil.copy(db, dbcopy)
    heasarc = Heasarc(dbcopy)
    yield heasarc
    os.remove(dbcopy)


@pytest.fixture
def setup():
    heasarc = Heasarc("astrostash/heasarc/tests/data/processed-conflict.db")
    yield heasarc


@pytest.fixture
def remote_setup(tmp_path):
    db_path = str(tmp_path / "test_astrostash.db")
    heasarc = Heasarc(db_path)
    yield heasarc


@pytest.mark.remote
def test_list_catalogs(remote_setup):
    heasarc = remote_setup
    cat_list_get = heasarc.list_catalogs()
    assert "nicermastr" in cat_list_get["name"].values
    assert heasarc._check_catalog_exists("xtemaster") is True
    assert heasarc.ldb._check_table_exists("heasarc_catalog_list") is True
    assert heasarc.ldb._check_query_response_link(1, 1) != 0
    # Next pull from stashed heasarc_catalog_list table
    just1 = heasarc.list_catalogs(keywords="xte", master=True)
    assert len(just1) == 1
    mrefresh = heasarc.list_catalogs(
        keywords="xte",
        master=True,
        refresh=True)
    assert just1.equals(mrefresh) is True
    cat_list_stash = heasarc.list_catalogs()
    pd.testing.assert_frame_equal(
        cat_list_get.sort_values("name").reset_index(drop=True),
        cat_list_stash.sort_values("name").reset_index(drop=True))


@pytest.mark.remote
def test_query_region(remote_setup):
    heasarc = remote_setup
    pos = SkyCoord.from_name('ngc 3783')
    ngc_table1 = heasarc.query_region(position=pos, catalog='numaster')
    assert heasarc.ldb._check_table_exists("numaster") is True
    ngc_table2 = heasarc.query_region(
        position=pos,
        catalog='numaster',
        refresh_rate=30)
    assert heasarc.ldb.get_refresh_rate(2) == 30
    pd.testing.assert_frame_equal(ngc_table1, ngc_table2)


@pytest.mark.remote
def test_query_object(copy_dir_setup):
    heasarc = Heasarc()
    init_query = heasarc.query_object("crab", catalog="nicermastr")
    assert heasarc.ldb._check_table_exists("nicermastr") is True
    alias_query = heasarc.query_object("PSR B0531+21", catalog="nicermastr")
    pd.testing.assert_frame_equal(init_query, alias_query)
    os.remove("astrostash.db")
    heasarc2 = copy_dir_setup
    crab_refresh = heasarc2.query_object(
        "crab", catalog="nicermastr", refresh_rate=2
        )
    assert len(alias_query) == len(crab_refresh)
    changed_row = crab_refresh.loc[
        crab_refresh["obsid"] == "2013020101"
        ].reset_index(drop=True)
    assert len(changed_row) == 1
    assert changed_row.at[0, "processing_status"] == "VALIDATED"
    # Test pull existing data
    aql_x1 = heasarc2.query_object("AQL X-1", catalog="nicermastr")
    assert len(aql_x1) == 302


@pytest.mark.remote
def test_query_tap(setup):
    setup.query_tap("SELECT * FROM uhuru4", catalog="uhuru4")
    assert setup.ldb._check_table_exists("uhuru4") is True


@pytest.mark.remote
def test_locate_data(setup):
    crabdf = setup.query_object("PSR B0531+21", catalog="nicermastr")
    products = setup.locate_data(crabdf, "nicermastr")
    expected_columns = ['rowid', 'access_url', 'sciserver', 'aws',
                        'content_length', 'error_message', 'local_id',
                        'location']
    assert products.columns.to_list() == expected_columns
    assert len(products["location"].dropna()) == 0


@pytest.mark.remote
def test_download_data(copy_dir_setup):
    heasarc = copy_dir_setup
    crabdf = heasarc.query_object("PSR B0531+21", catalog="nicermastr",
                                  mode="refresh")
    products = heasarc.locate_data(crabdf, "nicermastr")
    # Identify the Crab observation by stable obsid; derive the volatile rowid
    target = crabdf.loc[crabdf["obsid"] == "1013010107"]
    assert len(target) == 1
    rowid = str(target["__row"].iloc[0])
    sel = products.loc[products["rowid"] == rowid]
    assert len(sel) >= 1
    heasarc.download_data(sel, "nicermastr", host="heasarc", location=".")
    local_paths = heasarc.ldb.get_local_data_paths_by_catalog("nicermastr")
    expected_dir = str(pl.Path("./1013010107").resolve())
    dummy_frame = pd.DataFrame({
        "id": [1],
        "catalog": ["nicermastr"],
        "rowid": [rowid],
        "location": [expected_dir]
    })
    pd.testing.assert_frame_equal(local_paths, dummy_frame)
    shutil.rmtree(expected_dir)


@pytest.mark.remote
def test_stash_full_catalog(remote_setup):
    h = remote_setup
    h.stash_full_catalog("uhuru4", chunk_size=200)
    assert h.ldb._check_table_exists("uhuru4")
    result = h.query_region(catalog="uhuru4", spatial="all-sky", mode="local")
    assert len(result) == 339


@pytest.mark.remote
def test_stash_cache_then_mirror(remote_setup):
    h = remote_setup
    # Cache First
    pos = SkyCoord(ra=83.633, dec=22.015, unit='deg')
    h.query_region(position=pos, catalog='uhuru4', radius='5deg')
    assert h.ldb._check_table_exists("uhuru4")
    cached_count = len(
        h.query_region(catalog='uhuru4', spatial='all-sky', mode='local'))
    assert cached_count < 339
    # Mirror full catalog
    h.stash_full_catalog("uhuru4", chunk_size=200)
    result = h.query_region(catalog="uhuru4", spatial="all-sky", mode="local")
    assert len(result) == 339
    assert result["__row"].is_unique


@pytest.mark.remote
def test_stash_mirror_then_cache(remote_setup):
    h = remote_setup
    # Mirror first
    h.stash_full_catalog("uhuru4", chunk_size=200)
    assert h.ldb._check_table_exists("uhuru4")
    full_count = len(
        h.query_region(catalog="uhuru4", spatial="all-sky", mode="local"))
    assert full_count == 339
    # Cache second
    pos = SkyCoord(ra=83.633, dec=22.015, unit='deg')
    h.query_region(position=pos, catalog='uhuru4', radius='5deg')
    result = h.query_region(catalog="uhuru4", spatial="all-sky", mode="local")
    assert len(result) == 339
    assert result["__row"].is_unique


def test_query_region_local_cone(setup):
    pos = SkyCoord(ra=83.633, dec=22.015, unit='deg')
    result = setup.query_region(position=pos, catalog='nicermastr',
                                radius='0.5deg', mode='local')
    assert not result.empty
    assert len(result) == 188
    assert 'ra' in result.columns
    assert 'dec' in result.columns
    assert 'name' in result.columns


def test_query_region_local_cone_quantity(setup):
    from astropy import units as u
    pos = SkyCoord(ra=83.633, dec=22.015, unit='deg')
    result = setup.query_region(position=pos, catalog='nicermastr',
                                radius=0.5 * u.deg, mode='local')
    assert not result.empty
    assert len(result) == 188


def test_query_region_local_allsky(setup):
    result = setup.query_region(catalog='uhuru4',
                                spatial='all-sky', mode='local')
    assert len(result) == 339


def test_query_region_local_no_table(setup):
    with pytest.raises(ValueError, match="does not exist"):
        setup.query_region(catalog='nonexistent', mode='local',
                           spatial='all-sky')


def test_query_region_local_missing_position(setup):
    with pytest.raises(ValueError, match="position is required"):
        setup.query_region(catalog='nicermastr', mode='local',
                           radius='1deg')


def test_query_region_local_default_radius(setup):
    pos = SkyCoord(ra=83.633, dec=22.015, unit='deg')
    result = setup.query_region(position=pos, catalog='nicermastr', mode='local')
    assert not result.empty


def test_query_region_local_box(setup):
    pos = SkyCoord(ra=83.633, dec=22.015, unit='deg')
    result = setup.query_region(position=pos, catalog='nicermastr',
                                spatial='box', width='0.01deg', mode='local')
    assert not result.empty
    # All results should be within the box
    assert all(result['ra'] >= 83.633 - 0.005)
    assert all(result['ra'] <= 83.633 + 0.005)
    assert all(result['dec'] >= 22.015 - 0.005)
    assert all(result['dec'] <= 22.015 + 0.005)


def test_query_region_local_box_missing_width(setup):
    pos = SkyCoord(ra=83.633, dec=22.015, unit='deg')
    with pytest.raises(ValueError, match="width is required"):
        setup.query_region(position=pos, catalog='nicermastr',
                           spatial='box', mode='local')


def test_query_region_local_polygon(setup):
    verts = [(83.62, 22.01), (83.65, 22.01), (83.65, 22.03), (83.62, 22.03)]
    result = setup.query_region(catalog='nicermastr',
                                spatial='polygon',
                                polygon=verts, mode='local')
    assert not result.empty
    # All results should be within the polygon bounds
    assert all(result['ra'] >= 83.62)
    assert all(result['ra'] <= 83.65)
    assert all(result['dec'] >= 22.01)
    assert all(result['dec'] <= 22.03)


def test_query_region_local_polygon_missing_polygon(setup):
    with pytest.raises(ValueError, match="polygon is required"):
        setup.query_region(catalog='nicermastr',
                           spatial='polygon', mode='local')


def test_query_region_local_unknown_spatial(setup):
    with pytest.raises(ValueError, match="Unknown spatial mode"):
        setup.query_region(catalog='nicermastr',
                           spatial='invalid', mode='local')


@pytest.mark.skip(reason="Need to find a heasarc table that has no ra or dec")
def test_query_region_local_no_ra_dec(setup):
    # heasarc_catalog_list has no ra/dec columns
    with pytest.raises(ValueError, match="has no 'ra' and 'dec' columns"):
        setup.query_region(catalog='heasarc_catalog_list',
                           spatial='all-sky', mode='local')


def test_query_region_invalid_mode(setup):
    pos = SkyCoord(ra=83.633, dec=22.015, unit='deg')
    with pytest.raises(ValueError, match="Unknown mode"):
        setup.query_region(position=pos, catalog='nicermastr',
                           radius='0.5deg', mode='bogus')


def test_get_default_radius_from_meta(setup):
    radius = setup._get_default_radius('nicermastr')
    assert radius.unit == u.deg
    expected = 15.0 * u.arcmin.to(u.deg)
    assert radius.value == pytest.approx(expected, rel=1e-6)


def test_query_region_local_override_default_radius(setup):
    pos = SkyCoord(ra=83.633, dec=22.015, unit='deg')
    result_small = setup.query_region(
        position=pos, catalog='nicermastr', radius='0.01deg', mode='local')
    result_default = setup.query_region(
        position=pos, catalog='nicermastr', mode='local')
    assert len(result_small) < len(result_default)


def test_check_catalog_exists(setup):
    assert setup._check_catalog_exists("nicermastr") is True
    assert setup._check_catalog_exists("uhuru4") is True
    with pytest.raises(ValueError, match="does not exist @ HEASARC"):
        setup._check_catalog_exists("nonexistent123")


def test_heasarc_mixed_sqlite_and_postgres_params():
    with pytest.raises(ValueError, match="Cannot specify both"):
        Heasarc(
            db_name="some/path.db",
            pg_host="localhost",
            pg_dbname="testdb",
            pg_user="user",
            pg_password="pass"
        )
