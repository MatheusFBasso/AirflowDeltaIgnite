"""
Run by the superset container at every start, after `superset init`:

1. Saves the DuckDB secret that lets the dashboards read the lakehouse bucket. A persistent secret lives in a file of
   secret_directory, and every DuckDB connection with that directory loads it: the database of the dashboards
   (duckdb:///:memory:) opens one per query. The keys come from S3_ACCESS_KEY/S3_SECRET_KEY in .env.
2. Imports each folder of superset/dashboards (a dashboard export) with all it holds: database, datasets, charts and
   dashboard. The repo wins: what was changed only in the UI is overwritten, so export it into the folder to keep it.
   `superset import-dashboards` would keep an existing database, dataset or chart as it was. The export masks the
   password of a Postgres database: it is POSTGRES_PASSWORD from .env.
"""
import os
from pathlib import Path

import duckdb
import yaml
from flask import g

from superset.app import create_app

DUCKDB = {'extension_directory': '/app/duckdb_extensions', 'secret_directory': '/app/superset_home/duckdb_secrets'}
DASHBOARDS = Path('/app/dashboards')


def save_duckdb_secret() -> None:
    duckdb.connect(config=DUCKDB).execute(f"""
        CREATE OR REPLACE PERSISTENT SECRET lakehouse (
            TYPE s3, KEY_ID '{os.environ['AWS_ACCESS_KEY_ID']}', SECRET '{os.environ['AWS_SECRET_ACCESS_KEY']}',
            ENDPOINT 'seaweedfs:8333', URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')
    """)
    print('DuckDB secret for s3://lakehouse saved', flush=True)


def bundle(folder: Path) -> dict[str, str]:
    """The YAML files of a dashboard export, declared as an assets bundle (the import that overwrites everything)."""
    contents = {path.relative_to(folder).as_posix(): path.read_text() for path in folder.rglob('*.yaml')}
    contents['metadata.yaml'] = yaml.safe_dump({**yaml.safe_load(contents['metadata.yaml']), 'type': 'assets'})
    return contents


def import_dashboards() -> None:
    with create_app().app_context():
        from superset.commands.importers.v1.assets import ImportAssetsCommand
        from superset.extensions import security_manager

        g.user = security_manager.find_user(username=os.environ['SUPERSET_ADMIN_USER'])  # imports check permissions
        for folder in sorted(path for path in DASHBOARDS.iterdir() if path.is_dir()):
            contents = bundle(folder)
            passwords = {name: os.environ['POSTGRES_PASSWORD'] for name, text in contents.items()
                         if name.startswith('databases/') and 'XXXXXXXXXX' in text}
            ImportAssetsCommand(contents, passwords=passwords).run()
            print(f'Dashboard folder {folder.name} imported', flush=True)


if __name__ == '__main__':
    save_duckdb_secret()
    import_dashboards()
