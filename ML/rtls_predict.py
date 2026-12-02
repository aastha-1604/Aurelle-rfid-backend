"""Aurelle live RTLS predictor. Run: python ML/rtls_predict.py
Read-only test of live FastAPI RFID observations; does not modify inventory.
"""
import argparse
from collections import Counter, defaultdict, deque
from datetime import datetime, timezone
import json
from pathlib import Path
import time
from urllib.request import urlopen

import joblib
import numpy as np
import pandas as pd

if __package__:
    from .rtls_train import FEATURES, extract_features
else:
    from rtls_train import FEATURES, extract_features

MODEL_PATH = Path(__file__).resolve().parent / 'models' / 'rtls_zone_model.joblib'


class ZonePredictor:
    def __init__(self, model_path=MODEL_PATH):
        # Only load the locally generated, trusted model file.
        self.bundle = joblib.load(model_path)
        if self.bundle.get('schema_version') != 1 or list(self.bundle['features']) != FEATURES:
            raise ValueError('Model feature schema does not match rtls_train.py')
        self.window_seconds = float(self.bundle['window_seconds'])
        self.minimum_reads = int(self.bundle['minimum_reads'])
        self.previous = {}  # EPC -> last five accepted/unknown votes
        self.confirmed = {}
        self.unsupported = {}
        self.min_score = 0.45  # heuristic, not calibrated probability

    def reset(self, epc=None):
        if epc is None:
            self.previous.clear()
            self.confirmed.clear()
            self.unsupported.clear()
        else:
            self.previous.pop(epc, None)
            self.confirmed.pop(epc, None)
            self.unsupported.pop(epc, None)

    def smooth(self, epc, vote):
        history = self.previous.setdefault(epc, deque(maxlen=5))
        history.append(vote)
        current = self.confirmed.get(epc, 'UNKNOWN')
        counts = Counter(x for x in history if x != 'UNKNOWN')
        # A new zone must be supported by recent consecutive votes as well
        # as a strict majority; initial acquisition may use two windows.
        recent = len(history) >= 2 and history[-1] == history[-2] == vote
        needed = max(2, len(history) // 2 + 1)
        if vote != 'UNKNOWN' and recent and counts[vote] >= needed:
            current = vote
            self.confirmed[epc] = vote
            self.unsupported[epc] = 0
        elif current != 'UNKNOWN':
            misses = 0 if vote == current else self.unsupported.get(epc, 0) + 1
            self.unsupported[epc] = misses
            if misses >= 3:
                self.confirmed.pop(epc, None)
                current = 'UNKNOWN'
        return current

    def predict_window(self, epc, observations):
        """Call once per complete, non-overlapping window for the same EPC."""
        epc = str(epc).strip().upper()
        features = extract_features(observations) if len(observations) >= self.minimum_reads else None
        if features is None:
            self.reset(epc)
            return 'UNKNOWN', 'UNKNOWN', 'insufficient readings'
        tag_model = self.bundle['tag_models'].get(epc)
        use_tag = self.bundle['prefer_tag_models'] and tag_model is not None
        model = tag_model if use_tag else self.bundle['global_model']
        frame = pd.DataFrame([features], columns=FEATURES)
        label = str(self.bundle['encoder'].inverse_transform(np.asarray(model.predict(frame), dtype=int))[0])
        score = None
        if hasattr(model, 'predict_proba'):
            # Use the score of the predicted class, not a calibrated confidence.
            probabilities = np.asarray(model.predict_proba(frame))[0]
            encoded = int(self.bundle['encoder'].transform([label])[0])
            matches = np.flatnonzero(np.asarray(model.classes_) == encoded)
            if len(matches):
                candidate_score = float(probabilities[matches[0]])
                if np.isfinite(candidate_score):
                    score = candidate_score
        vote = label if score is None or score >= self.min_score else 'UNKNOWN'
        stable = self.smooth(epc, vote)
        source = 'tag-specific' if use_tag else 'global'
        if score is not None:
            source += f' | score={score:.2f}'
            if vote == 'UNKNOWN':
                source += ' | low score'
        return label, stable, source


def get_json(base, path):
    with urlopen(base.rstrip('/') + path, timeout=2) as response:
        return json.load(response)


def observation_time(row):
    stamp = datetime.fromisoformat(str(row['timestamp']).replace('Z', '+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('Expected timezone-aware observation timestamp')
    return stamp.timestamp()


def run_live(predictor, base):
    cursor = None
    buffers = defaultdict(deque)
    start = None
    print('AURELLE LIVE RTLS | Ctrl+C to stop', flush=True)
    print(f'Model: {predictor.bundle["selected_model"]} | Window: {predictor.window_seconds:g}s', flush=True)
    print('RAW = current prediction; STABLE = five-window voting + hysteresis.', flush=True)
    while True:
        try:
            healthy = get_json(base, '/api/rfid/health').get('reader_healthy', False)
            if not healthy:
                raise RuntimeError('Reader unhealthy')
            if cursor is None:
                initial = get_json(base, '/api/rtls/observations?after_id=0&limit=1')
                cursor = int(initial['latest_id'] or 0)
                start = datetime.now(timezone.utc).timestamp()
            data = get_json(base, f'/api/rtls/observations?after_id={cursor}&limit=500')
            oldest = data.get('oldest_id')
            latest = int(data['latest_id'] or 0)
            if latest < cursor or (oldest is not None and int(oldest) > cursor + 1):
                raise RuntimeError('Observation stream restarted or overflowed')
            for row in data['observations']:
                oid = int(row['observation_id'])
                if oid <= cursor:
                    continue
                cursor = oid
                ts = observation_time(row)
                if ts >= start:
                    buffers[str(row['epc']).strip().upper()].append((ts, row))
            now = datetime.now(timezone.utc).timestamp()
            # Allow in-flight batch delivery before closing each window.
            # Process only complete, caught-up windows.
            if cursor >= latest and now >= start + predictor.window_seconds + 0.5:
                end = start + predictor.window_seconds
                print('\n' + datetime.now().strftime('%H:%M:%S'), flush=True)
                for epc in sorted(set(buffers) | set(predictor.previous)):
                    buf = buffers[epc]
                    readings = []
                    while buf and buf[0][0] < end:
                        ts, row = buf.popleft()
                        if ts >= start:
                            readings.append(row)
                    raw, stable, source = predictor.predict_window(epc, readings)
                    print(f'{epc} | reads={len(readings):3d} | RAW={raw:7s} | STABLE={stable:7s} | {source}', flush=True)
                    if not buf and not readings:
                        buffers.pop(epc, None)
                if not buffers and not predictor.previous:
                    print('No current RFID readings', flush=True)
                start = end
                # Do not replay stale windows after a long interruption.
                if now - start > 2 * predictor.window_seconds:
                    raise RuntimeError('Live processing fell behind')
        except (OSError, RuntimeError, ValueError, KeyError) as error:
            cursor, start = None, None
            buffers.clear()
            predictor.reset()
            print(f'UNKNOWN | {error}', flush=True)
            time.sleep(1)
        time.sleep(0.25)

"""Aurelle live RTLS predictor. Run: python ML/rtls_predict.py
Publishes live RTLS snapshots without modifying inventory.
"""
import argparse
from collections import Counter, defaultdict, deque
from datetime import datetime, timezone
import json
import os
import tempfile
from pathlib import Path
import time
from urllib.request import urlopen

import joblib
import numpy as np
import pandas as pd

if __package__:
    from .rtls_train import FEATURES, extract_features
else:
    from rtls_train import FEATURES, extract_features

MODEL_PATH = Path(__file__).resolve().parent / 'models' / 'rtls_zone_model.joblib'
SNAPSHOT_PATH = Path(__file__).resolve().parent / 'data' / 'rtls_live.json'


def publish_snapshot(items, window_seconds, status='live'):
    # Atomic replacement: readers never see a partially written JSON file.
    SNAPSHOT_PATH.parent.mkdir(parents=True, exist_ok=True)
    data = {'status': status, 'updated_at': datetime.now(timezone.utc).isoformat(),
            'window_seconds': window_seconds, 'items': items}
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8', dir=SNAPSHOT_PATH.parent, delete=False) as f:
            tmp = f.name
            json.dump(data, f, allow_nan=False)
        os.replace(tmp, SNAPSHOT_PATH)
    finally:
        if tmp is not None and os.path.exists(tmp):
            os.unlink(tmp)



class ZonePredictor:
    def __init__(self, model_path=MODEL_PATH):
        # Only load the locally generated, trusted model file.
        self.bundle = joblib.load(model_path)
        if self.bundle.get('schema_version') != 1 or list(self.bundle['features']) != FEATURES:
            raise ValueError('Model feature schema does not match rtls_train.py')
        self.window_seconds = float(self.bundle['window_seconds'])
        self.minimum_reads = int(self.bundle['minimum_reads'])
        self.previous = {}  # EPC -> last five accepted/unknown votes
        self.confirmed = {}
        self.unsupported = {}
        self.min_score = 0.45  # heuristic, not calibrated probability

    def reset(self, epc=None):
        if epc is None:
            self.previous.clear()
            self.confirmed.clear()
            self.unsupported.clear()
        else:
            self.previous.pop(epc, None)
            self.confirmed.pop(epc, None)
            self.unsupported.pop(epc, None)

    def smooth(self, epc, vote):
        history = self.previous.setdefault(epc, deque(maxlen=5))
        history.append(vote)
        current = self.confirmed.get(epc, 'UNKNOWN')
        counts = Counter(x for x in history if x != 'UNKNOWN')
        # A new zone must be supported by recent consecutive votes as well
        # as a strict majority; initial acquisition may use two windows.
        recent = len(history) >= 2 and history[-1] == history[-2] == vote
        needed = max(2, len(history) // 2 + 1)
        if vote != 'UNKNOWN' and recent and counts[vote] >= needed:
            current = vote
            self.confirmed[epc] = vote
            self.unsupported[epc] = 0
        elif current != 'UNKNOWN':
            misses = 0 if vote == current else self.unsupported.get(epc, 0) + 1
            self.unsupported[epc] = misses
            if misses >= 3:
                self.confirmed.pop(epc, None)
                current = 'UNKNOWN'
        return current

    def predict_window(self, epc, observations):
        """Call once per complete, non-overlapping window for the same EPC."""
        epc = str(epc).strip().upper()
        features = extract_features(observations) if len(observations) >= self.minimum_reads else None
        if features is None:
            self.reset(epc)
            return 'UNKNOWN', 'UNKNOWN', 'insufficient readings'
        tag_model = self.bundle['tag_models'].get(epc)
        use_tag = self.bundle['prefer_tag_models'] and tag_model is not None
        model = tag_model if use_tag else self.bundle['global_model']
        frame = pd.DataFrame([features], columns=FEATURES)
        label = str(self.bundle['encoder'].inverse_transform(np.asarray(model.predict(frame), dtype=int))[0])
        score = None
        if hasattr(model, 'predict_proba'):
            # Use the score of the predicted class, not a calibrated confidence.
            probabilities = np.asarray(model.predict_proba(frame))[0]
            encoded = int(self.bundle['encoder'].transform([label])[0])
            matches = np.flatnonzero(np.asarray(model.classes_) == encoded)
            if len(matches):
                candidate_score = float(probabilities[matches[0]])
                if np.isfinite(candidate_score):
                    score = candidate_score
        vote = label if score is None or score >= self.min_score else 'UNKNOWN'
        stable = self.smooth(epc, vote)
        source = 'tag-specific' if use_tag else 'global'
        if score is not None:
            source += f' | score={score:.2f}'
            if vote == 'UNKNOWN':
                source += ' | low score'
        return label, stable, source


def get_json(base, path):
    with urlopen(base.rstrip('/') + path, timeout=2) as response:
        return json.load(response)


def observation_time(row):
    stamp = datetime.fromisoformat(str(row['timestamp']).replace('Z', '+00:00'))
    if stamp.tzinfo is None:
        raise ValueError('Expected timezone-aware observation timestamp')
    return stamp.timestamp()


def run_live(predictor, base):
    cursor = None
    buffers = defaultdict(deque)
    start = None
    print('AURELLE LIVE RTLS | Ctrl+C to stop', flush=True)
    print(f'Model: {predictor.bundle["selected_model"]} | Window: {predictor.window_seconds:g}s', flush=True)
    print('RAW = current prediction; STABLE = five-window voting + hysteresis.', flush=True)
    publish_snapshot([], predictor.window_seconds, 'starting')
    while True:
        try:
            healthy = get_json(base, '/api/rfid/health').get('reader_healthy', False)
            if not healthy:
                raise RuntimeError('Reader unhealthy')
            if cursor is None:
                initial = get_json(base, '/api/rtls/observations?after_id=0&limit=1')
                cursor = int(initial['latest_id'] or 0)
                start = datetime.now(timezone.utc).timestamp()
            data = get_json(base, f'/api/rtls/observations?after_id={cursor}&limit=500')
            oldest = data.get('oldest_id')
            latest = int(data['latest_id'] or 0)
            if latest < cursor or (oldest is not None and int(oldest) > cursor + 1):
                raise RuntimeError('Observation stream restarted or overflowed')
            for row in data['observations']:
                oid = int(row['observation_id'])
                if oid <= cursor:
                    continue
                cursor = oid
                ts = observation_time(row)
                if ts >= start:
                    buffers[str(row['epc']).strip().upper()].append((ts, row))
            now = datetime.now(timezone.utc).timestamp()
            # Allow in-flight batch delivery before closing each window.
            # Process only complete, caught-up windows.
            if cursor >= latest and now >= start + predictor.window_seconds + 0.5:
                end = start + predictor.window_seconds
                print('\n' + datetime.now().strftime('%H:%M:%S'), flush=True)
                snapshot = []
                for epc in sorted(set(buffers) | set(predictor.previous)):
                    buf = buffers[epc]
                    readings = []
                    while buf and buf[0][0] < end:
                        ts, row = buf.popleft()
                        if ts >= start:
                            readings.append(row)
                    raw, stable, source = predictor.predict_window(epc, readings)
                    print(f'{epc} | reads={len(readings):3d} | RAW={raw:7s} | STABLE={stable:7s} | {source}', flush=True)
                    if readings:
                        snapshot.append({'epc': epc, 'zone': stable, 'raw_zone': raw,
                                         'reads': len(readings), 'source': source,
                                         'observed_at': datetime.fromtimestamp(max(observation_time(row) for row in readings), timezone.utc).isoformat()})
                    if not buf and not readings:
                        buffers.pop(epc, None)
                if not buffers and not predictor.previous:
                    print('No current RFID readings', flush=True)
                publish_snapshot(snapshot, predictor.window_seconds)
                start = end
                # Do not replay stale windows after a long interruption.
                if now - start > 2 * predictor.window_seconds:
                    raise RuntimeError('Live processing fell behind')
        except (OSError, RuntimeError, ValueError, KeyError) as error:
            cursor, start = None, None
            buffers.clear()
            predictor.reset()
            try:
                publish_snapshot([], predictor.window_seconds, 'offline')
            except OSError as snapshot_error:
                print(f'Snapshot write failed: {snapshot_error}', flush=True)
            print(f'UNKNOWN | {error}', flush=True)
            time.sleep(1)
        time.sleep(0.25)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--model', type=Path, default=MODEL_PATH)
    parser.add_argument('--api', default='http://127.0.0.1:8001')
    args = parser.parse_args()
    predictor = ZonePredictor(args.model)
    try:
        run_live(predictor, args.api)
    except KeyboardInterrupt:
        print('\nLive RTLS stopped.')
    finally:
        publish_snapshot([], predictor.window_seconds, 'offline')

if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--model', type=Path, default=MODEL_PATH)
    parser.add_argument('--api', default='http://127.0.0.1:8001')
    args = parser.parse_args()
    try:
        run_live(ZonePredictor(args.model), args.api)
    except KeyboardInterrupt:
        print('\nLive RTLS stopped.')
