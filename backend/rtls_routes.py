"""RTLS snapshot API and dashboard; independent of inventory routes."""
from datetime import datetime, timezone
from pathlib import Path
import hmac
import json
import math
import os
import tempfile
from fastapi import APIRouter, Header, HTTPException, Response
from fastapi.responses import FileResponse

router = APIRouter()
SNAPSHOT_PATH = Path(__file__).resolve().parent.parent / 'ML' / 'data' / 'rtls_live.json'
ZONES = {'NORTH', 'SOUTH', 'EAST', 'WEST', 'UNKNOWN'}
STATUSES = {'live', 'starting', 'offline'}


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


@router.post('/api/rtls/snapshot')
def receive_snapshot(data: dict, x_rtls_key: str = Header(default='')):
    key = os.environ.get('RTLS_PUBLISH_KEY', '').strip()
    if not key:
        raise HTTPException(503, 'RTLS publishing is not configured')
    if not hmac.compare_digest(x_rtls_key.encode('utf-8'), key.encode('utf-8')):
        raise HTTPException(401, 'Invalid RTLS key')
    try:
        status = data['status']
        updated = datetime.fromisoformat(data['updated_at'])
        age = (datetime.now(timezone.utc) - updated).total_seconds()
        window = float(data['window_seconds'])
        items = data['items']
        if (status not in STATUSES or not math.isfinite(window) or not 0 < window <= 120
                or age < -2 or age > max(8, 2 * window + 2)
                or not isinstance(items, list) or len(items) > 1000):
            raise ValueError('Invalid snapshot')
        cleaned = []
        seen = set()
        for item in items:
            epc = item['epc']
            zone = item['zone']
            raw = item['raw_zone']
            reads = item['reads']
            source = item['source']
            observed = datetime.fromisoformat(item['observed_at'])
            if (not isinstance(epc, str) or not 0 < len(epc) <= 128 or epc in seen
                    or zone not in ZONES or raw not in ZONES
                    or type(reads) is not int or reads < 0
                    or not isinstance(source, str) or len(source) > 512
                    or observed.tzinfo is None):
                raise ValueError('Invalid RTLS item')
            seen.add(epc)
            cleaned.append({'epc': epc, 'zone': zone, 'raw_zone': raw, 'reads': reads,
                            'source': source, 'observed_at': observed.isoformat()})
        snapshot = {'status': status, 'updated_at': updated.isoformat(),
                    'window_seconds': window, 'items': cleaned if status == 'live' else []}
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError):
        raise HTTPException(422, 'Invalid RTLS snapshot')
    tmp = None
    try:
        SNAPSHOT_PATH.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=SNAPSHOT_PATH.parent, delete=False) as f:
            tmp = f.name
            json.dump(snapshot, f, allow_nan=False)
        os.replace(tmp, SNAPSHOT_PATH)
    except OSError:
        raise HTTPException(503, 'Unable to store RTLS snapshot')
    finally:
        if tmp is not None and os.path.exists(tmp):
            os.unlink(tmp)
    return {'status': 'accepted', 'count': len(snapshot['items'])}


@router.get('/api/rtls/locations')
def locations(response: Response):
    response.headers['Cache-Control'] = 'no-store'
    return load_locations()


@router.get('/rtls-dashboard', include_in_schema=False)
def rtls_dashboard():
    return FileResponse(Path(__file__).with_name('Aurelle_Live.html'),
                        media_type='text/html', headers={'Cache-Control': 'no-store'})
