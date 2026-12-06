"""Downloads one Studio Ghibli API endpoint into its raw folder."""
from datetime import datetime

from common.extract import get_json, save_json
from common.utils import log
from ghibli.utils.paths import raw_bronze

API = 'https://ghibliapi.vercel.app'
ENDPOINTS = ['films', 'people', 'locations', 'species', 'vehicles']


def extract(endpoint: str, folder: str = raw_bronze) -> str:
    """Saves the endpoint in the envelope of a GBFS feed, so bronze reads every API the same way."""
    if endpoint not in ENDPOINTS:
        raise ValueError(f'{endpoint} is not one of {ENDPOINTS}')
    data = get_json(f'{API}/{endpoint}')
    now = datetime.now()
    record = {'type': endpoint, 'data': data, 'ttl': len(data), 'version': 1.0, 'last_updated': now.timestamp()}
    path = save_json([record], f'{folder}/{endpoint}', f'extracted_at_{now:%Y_%m_%dT%H_%M}')
    log(f'GHIBLI | {endpoint} | {len(data)} items -> {path}')
    return path
