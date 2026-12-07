"""Downloads the Olist dataset from Kaggle and unzips its CSV files into the raw folder."""
import os
import zipfile
from tempfile import TemporaryFile

from common.extract import extract_run, get
from olist.utils.paths import raw_bronze

KAGGLE_API = 'https://www.kaggle.com/api/v1'


def download_dataset(owner_slug: str = 'olistbr', dataset_slug: str = 'brazilian-ecommerce',
                     extract_dir: str = raw_bronze) -> list[str]:
    """Downloads and unzips the dataset; every CSV ends up as olist_<name>.csv. Returns the CSV names."""
    username, key = os.getenv('KAGGLE_USERNAME'), os.getenv('KAGGLE_KEY')
    if not username or not key:
        raise ValueError('Set KAGGLE_USERNAME and KAGGLE_KEY in the .env file.')
    with extract_run('olist', dataset_slug) as run:
        response = get(f'{KAGGLE_API}/datasets/download/{owner_slug}/{dataset_slug}', auth=(username, key),
                       stream=True, timeout=60)
        with TemporaryFile() as archive:
            for chunk in response.iter_content(chunk_size=1 << 20):
                archive.write(chunk)
            run.bytes = archive.tell()  # the archive downloaded
            with zipfile.ZipFile(archive) as zip_file:
                zip_file.extractall(extract_dir)

        names = []
        for name in sorted(os.listdir(extract_dir)):
            if name.endswith('.csv'):
                if not name.startswith('olist_'):  # product_category_name_translation.csv
                    os.rename(f'{extract_dir}/{name}', f'{extract_dir}/olist_{name}')
                    name = f'olist_{name}'
                names.append(name)
        run.records = len(names)  # CSV files
    return names
