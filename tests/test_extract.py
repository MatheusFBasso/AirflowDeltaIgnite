"""Extract steps with the HTTP calls replaced by fake responses."""
import io
import json
import zipfile

import pytest

import common.extract
from brewery.apis.brewery_api import extract_data
from divvy_bikes.apis.divvy_bikes import extract as extract_divvy
from ghibli.apis.ghibli import extract as extract_ghibli


class FakeResponse:
    def __init__(self, payload=None, content=b''):
        self.payload, self.content = payload, content

    def raise_for_status(self):
        pass

    def json(self):
        return self.payload

    def iter_content(self, chunk_size):
        yield self.content


def fake_brewery_api(total, served=None):
    """/meta reports `total`; the pages serve `served` breweries (default: the same total)."""
    served = total if served is None else served

    def get(url, params=None, timeout=None):
        if url.endswith('/meta'):
            return FakeResponse({'total': str(total)})
        first = (params['page'] - 1) * params['per_page']
        return FakeResponse([{'id': str(i)} for i in range(first, min(first + params['per_page'], served))])
    return get


def read(path):
    with open(path) as file:
        return json.load(file)


def test_brewery_saves_files_of_1000_breweries(monkeypatch, tmp_path):
    monkeypatch.setattr(common.extract.requests, 'get', fake_brewery_api(2500))

    assert extract_data(per_page=100, folder=str(tmp_path)) == 2500

    files = sorted(tmp_path.glob('PART_*_AT_*.json'))
    assert [len(read(f)) for f in files] == [1000, 1000, 500]
    assert {b['id'] for f in files for b in read(f)} == {str(i) for i in range(2500)}


def test_brewery_fails_when_the_pages_miss_breweries(monkeypatch, tmp_path):
    monkeypatch.setattr(common.extract.requests, 'get', fake_brewery_api(120, served=110))

    with pytest.raises(ValueError, match='/meta reports 120'):
        extract_data(per_page=50, folder=str(tmp_path))
    assert not list(tmp_path.iterdir())  # nothing saved


def test_divvy_saves_the_feed_in_its_folder(monkeypatch, tmp_path):
    feed = {'last_updated': 100, 'ttl': 60, 'version': '2.3', 'data': {'stations': [{'station_id': 's1'}]}}
    calls = []
    monkeypatch.setattr(common.extract.requests, 'get',
                        lambda url, params=None, timeout=None: calls.append(url) or FakeResponse(feed))

    path = extract_divvy('station_status', folder=str(tmp_path))

    assert calls == ['https://gbfs.lyft.com/gbfs/2.3/chi/en/station_status.json']
    assert path.startswith(f'{tmp_path}/station_status/extracted_at_') and read(path) == [feed]
    with pytest.raises(ValueError):
        extract_divvy('stations', folder=str(tmp_path))


def test_ghibli_wraps_the_endpoint_like_a_gbfs_feed(monkeypatch, tmp_path):
    films = [{'id': 'f1'}, {'id': 'f2'}]
    monkeypatch.setattr(common.extract.requests, 'get', lambda url, params=None, timeout=None: FakeResponse(films))

    [record] = read(extract_ghibli('films', folder=str(tmp_path)))

    assert (record['type'], record['data'], record['ttl'], record['version']) == ('films', films, 2, 1.0)
    assert record['last_updated'] > 0


def test_kaggle_unzips_and_prefixes_the_csv_names(monkeypatch, tmp_path):
    import olist.api.kaggle_olist as kaggle

    archive = io.BytesIO()
    with zipfile.ZipFile(archive, 'w') as z:
        z.writestr('olist_orders_dataset.csv', 'order_id\no1\n')
        z.writestr('product_category_name_translation.csv', 'a,b\n')
    seen = {}

    def get(url, auth=None, stream=None, timeout=None):
        seen.update(url=url, auth=auth)
        return FakeResponse(content=archive.getvalue())
    monkeypatch.setattr(kaggle.requests, 'get', get)
    monkeypatch.setenv('KAGGLE_USERNAME', 'user')
    monkeypatch.setenv('KAGGLE_KEY', 'key')

    names = kaggle.download_dataset(extract_dir=str(tmp_path))

    assert names == ['olist_orders_dataset.csv', 'olist_product_category_name_translation.csv']
    assert seen == {'url': 'https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce',
                    'auth': ('user', 'key')}


def test_kaggle_needs_credentials(monkeypatch, tmp_path):
    import olist.api.kaggle_olist as kaggle

    monkeypatch.delenv('KAGGLE_USERNAME', raising=False)
    with pytest.raises(ValueError, match='KAGGLE_USERNAME'):
        kaggle.download_dataset(extract_dir=str(tmp_path))
