"""HTTP and raw-file helpers for the extract tasks."""
import json
import os

import requests


def get_json(url: str, **params):
    response = requests.get(url, params=params or None, timeout=30)
    response.raise_for_status()
    return response.json()


def save_json(data, folder: str, name: str) -> str:
    """Writes data to <folder>/<name>.json, creating the folder, and returns the file path."""
    os.makedirs(folder, exist_ok=True)
    path = f'{folder}/{name}.json'
    with open(path, 'w', encoding='utf-8') as file:
        json.dump(data, file)
    return path
