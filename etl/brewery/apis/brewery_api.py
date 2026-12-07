"""Extracts every brewery of Open Brewery DB into raw JSON files of 1,000 breweries each."""
from datetime import date
from math import ceil

from brewery.utils.paths import raw_bronze
from common.extract import extract_run, get_json, save_json

API = 'https://api.openbrewerydb.org/v1/breweries'
FILE_SIZE = 1000


def extract_data(per_page: int = 50, folder: str = raw_bronze) -> int:
    """Downloads all the breweries page by page; fails if the count differs from /meta. Returns the count."""
    with extract_run('brewery', 'breweries') as run:
        total = int(get_json(f'{API}/meta')['total'])
        breweries = []
        for page in range(1, ceil(total / per_page) + 1):
            breweries += get_json(API, page=page, per_page=per_page)
        run.records = len(breweries)
        if len(breweries) != total:
            raise ValueError(f'/meta reports {total} breweries, the pages returned {len(breweries)}')

        day = date.today().strftime('%Y_%m_%d')
        for part, start in enumerate(range(0, total, FILE_SIZE), 1):
            save_json(breweries[start:start + FILE_SIZE], folder, f'PART_{part}_AT_{day}')
    return total
