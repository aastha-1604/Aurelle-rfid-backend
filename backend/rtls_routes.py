"""Read-only FastAPI endpoint for the local RTLS predictor snapshot."""
from datetime import datetime, timezone
from pathlib import Path
import json
import math
from fastapi import APIRouter, Response

router = APIRouter()
SNAPSHOT_PATH = Path(__file__).resolve().parent.parent / 'ML' / 'data' / 'rtls_live.json'
ZONES = {'NORTH', 'SOUTH', 'EAST', 'WEST', 'UNKNOWN'}


def load_locations():
    offline = {'status': 'offline', 'updated_at': None, 'count': 0, 'items': []}
    try:
        data = json.loads(SNAPSHOT_PATH.read_text(encoding='utf-8'))
        updated = datetime.fromisoformat(data['updated_at'])
        age = (datetime.now(timezone.utc) - updated).total_seconds()
        window = float(data['window_seconds'])
        if not math.isfinite(window) or window <= 0 or age < -2 or age > max(8, 2 * window + 2):
            return offline
        if data['status'] != 'live':
            return {**offline, 'status': data['status'] if data['status'] in ('starting', 'offline') else 'offline'}
        items = []
        for item in data['items']:
            if not isinstance(item, dict) or not item.get('epc'):
                continue
            items.append({**item, 'zone': item['zone'] if item.get('zone') in ZONES else 'UNKNOWN'})
        return {'status': 'live', 'updated_at': data['updated_at'], 'count': len(items), 'items': items}
    except (OSError, ValueError, TypeError, KeyError, AttributeError):
        return offline


@router.get('/api/rtls/locations')
def locations(response: Response):
    response.headers['Cache-Control'] = 'no-store'
    return load_locations()


@router.get('/rtls-dashboard', include_in_schema=False)
def rtls_dashboard():
    from fastapi.responses import FileResponse
    return FileResponse(Path(__file__).with_name('Aurelle_Live.html'),
                        media_type='text/html', headers={'Cache-Control': 'no-store'})
