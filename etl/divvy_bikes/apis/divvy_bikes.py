"""Downloads one Divvy GBFS feed (a JSON snapshot of the whole system) into the raw folder of that feed."""
from datetime import datetime

from common.extract import extract_run, get_json, save_json
from divvy_bikes.utils.paths import raw_bronze

GBFS = 'https://gbfs.lyft.com/gbfs/2.3/chi/en'
FEEDS = {  # feed name in this project -> GBFS file
    'bike_status': 'free_bike_status',
    'station_information': 'station_information',
    'station_status': 'station_status',
    'system_pricing_plan': 'system_pricing_plans',
    'vehicle_types': 'vehicle_types',
}


def extract(feed: str, folder: str = raw_bronze) -> str:
    """Saves the feed to <folder>/<feed>/extracted_at_<time>.json and returns the file path."""
    if feed not in FEEDS:
        raise ValueError(f'{feed} is not one of {list(FEEDS)}')
    with extract_run('divvy', feed) as run:
        snapshot = get_json(f'{GBFS}/{FEEDS[feed]}.json')
        run.records = sum(len(items) for items in snapshot.get('data', {}).values() if isinstance(items, list))
        return save_json([snapshot], f'{folder}/{feed}', f'extracted_at_{datetime.now():%Y_%m_%dT%H_%M}')
