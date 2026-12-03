"""Aurelle RTLS predictor: rolling windows and bounded zone retention.
Run from project root: python ML/rtls_predict.py
Reads RFID observations and writes only the local RTLS snapshot.
"""
import argparse
from collections import defaultdict, deque
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import tempfile
import time
from threading import Thread, Condition
from urllib.request import Request, urlopen

import joblib
import numpy as np
import pandas as pd

if __package__:
    from .rtls_train import FEATURES, extract_features
else:
    from rtls_train import FEATURES, extract_features

MODEL_PATH = Path(__file__).resolve().parent / 'models' / 'rtls_zone_model.joblib'
SNAPSHOT_PATH = Path(__file__).resolve().parent / 'data' / 'rtls_live.json'
PREDICTION_INTERVAL = 1.0
POLL_INTERVAL = 0.25
DELIVERY_GRACE = 0.5
ZONE_HOLD_SECONDS = 8.0
ZONES = {'NORTH', 'SOUTH', 'EAST', 'WEST'}



class CloudPublisher:
    """Send only the latest pending snapshot; never block RFID polling."""
    def __init__(self, base, key):
        self.url = base.rstrip('/') + '/api/rtls/snapshot'
        self.key = key
        self.condition = Condition()
        self.pending = None
        self.stopping = False
        self.worker = Thread(target=self.run, daemon=True)
        self.worker.start()

    def submit(self, data):
        with self.condition:
            self.pending = json.dumps(data, allow_nan=False).encode('utf-8')
            self.condition.notify()

    def run(self):
        while True:
            with self.condition:
                self.condition.wait_for(lambda: self.pending is not None or self.stopping)
                if self.pending is None:
                    return
                body, self.pending = self.pending, None
            try:
                request = Request(self.url, data=body, method='POST', headers={
                    'Content-Type': 'application/json', 'X-RTLS-Key': self.key})
                with urlopen(request, timeout=3) as response:
                    response.read()
                print('Cloud RTLS snapshot published', flush=True)
            except (OSError, ValueError) as error:
                print(f'Cloud publish failed: {error}', flush=True)

    def close(self):
        with self.condition:
            self.stopping = True
            self.condition.notify()
        self.worker.join(timeout=7)


cloud_publisher = None


def publish_snapshot(items, window_seconds, status='live'):
    SNAPSHOT_PATH.parent.mkdir(parents=True, exist_ok=True)
    data = {'status': status, 'updated_at': datetime.now(timezone.utc).isoformat(),
            'window_seconds': window_seconds, 'items': items}
    tmp = None
    try:
        with tempfile.NamedTemporaryFile(mode='w', encoding='utf-8',
                dir=SNAPSHOT_PATH.parent, delete=False) as f:
            tmp = f.name
            json.dump(data, f, allow_nan=False)
        os.replace(tmp, SNAPSHOT_PATH)
    finally:
        if tmp is not None and os.path.exists(tmp):
            os.unlink(tmp)
    if cloud_publisher is not None:
        cloud_publisher.submit(data)


class ZonePredictor:
    def __init__(self, model_path=MODEL_PATH, min_score=0.45):
        self.bundle = joblib.load(model_path)
        if (self.bundle.get('schema_version') != 1 or
                list(self.bundle['features']) != FEATURES):
            raise ValueError('Model feature schema does not match rtls_train.py')
        self.window_seconds = float(self.bundle['window_seconds'])
        self.minimum_reads = int(self.bundle['minimum_reads'])
        if not np.isfinite(self.window_seconds) or self.window_seconds <= 0 or self.minimum_reads < 1:
            raise ValueError('Invalid trained window or minimum reads')
        self.min_score = min_score
        self.previous = {}
        self.confirmed = {}
        self.last_supported = {}

    def reset(self, epc=None):
        for store in (self.previous, self.confirmed, self.last_supported):
            if epc is None:
                store.clear()
            else:
                store.pop(epc, None)

    def stable_zone(self, epc, now):
        if now - self.last_supported.get(epc, float('-inf')) >= ZONE_HOLD_SECONDS:
            self.confirmed.pop(epc, None)
            self.last_supported.pop(epc, None)
        return self.confirmed.get(epc, 'UNKNOWN')

    def smooth(self, epc, vote, now):
        current = self.stable_zone(epc, now)
        history = self.previous.setdefault(epc, deque(maxlen=3))
        history.append(vote)
        # Two consecutive matching votes constitute a majority of three.
        if vote in ZONES:
            if len(history) >= 2 and history[-2] == vote:
                self.confirmed[epc] = vote
                self.last_supported[epc] = now
            elif vote == current:
                self.last_supported[epc] = now
        return self.stable_zone(epc, now)

    def predict_window(self, epc, observations, now):
        features = (extract_features(observations)
                    if len(observations) >= self.minimum_reads else None)
        if features is None:
            return 'UNKNOWN', self.smooth(epc, 'UNKNOWN', now), 'insufficient readings'
        tag_model = self.bundle['tag_models'].get(epc)
        use_tag = self.bundle['prefer_tag_models'] and tag_model is not None
        model = tag_model if use_tag else self.bundle['global_model']
        frame = pd.DataFrame([features], columns=FEATURES)
        predicted = np.asarray(model.predict(frame), dtype=int)
        label = str(self.bundle['encoder'].inverse_transform(predicted)[0]).strip().upper()
        score = None
        if hasattr(model, 'predict_proba'):
            probabilities = np.asarray(model.predict_proba(frame))[0]
            # Match the encoded predicted class, preserving the trained schema.
            encoded = int(predicted[0])
            matches = np.flatnonzero(np.asarray(model.classes_) == encoded)
            if len(matches):
                candidate = float(probabilities[matches[0]])
                if np.isfinite(candidate):
                    score = candidate
        vote = label if label in ZONES and (score is None or score >= self.min_score) else 'UNKNOWN'
        stable = self.smooth(epc, vote, now)
        source = 'tag-specific' if use_tag else 'global'
        if score is not None:
            source += f' | score={score:.2f}'
            if score < self.min_score:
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


def run_live(predictor, base, presence_seconds=4.0):
    cursor = None
    buffers = defaultdict(deque)
    last_seen = {}
    last_voted = {}
    next_prediction = 0.0
    next_health = 0.0
    started_at = 0.0
    print('AURELLE LIVE RTLS | Ctrl+C to stop', flush=True)
    print(f'Model: {predictor.bundle["selected_model"]} | Window: {predictor.window_seconds:g}s '
          f'| Step: {PREDICTION_INTERVAL:g}s | Minimum reads: {predictor.minimum_reads} '
          f'| Score threshold: {predictor.min_score:g}', flush=True)
    publish_snapshot([], predictor.window_seconds, 'starting')
    while True:
        try:
            if time.monotonic() >= next_health:
                if not get_json(base, '/api/rfid/health').get('reader_healthy', False):
                    raise RuntimeError('Reader unhealthy')
                next_health = time.monotonic() + 1.0
            if cursor is None:
                initial = get_json(base, '/api/rtls/observations?after_id=0&limit=1')
                cursor = int(initial['latest_id'] or 0)
                started_at = time.time()
                next_prediction = time.monotonic() + predictor.window_seconds + DELIVERY_GRACE
                publish_snapshot([], predictor.window_seconds, 'starting')
            # Drain multiple pages without sleeping between them.
            caught_up = False
            for _ in range(8):
                data = get_json(base, f'/api/rtls/observations?after_id={cursor}&limit=500')
                oldest = data.get('oldest_id')
                latest = int(data['latest_id'] or 0)
                if latest < cursor or (oldest is not None and int(oldest) > cursor + 1):
                    raise RuntimeError('Observation stream restarted or overflowed')
                before = cursor
                for row in sorted(data['observations'], key=lambda r: int(r['observation_id'])):
                    oid = int(row['observation_id'])
                    if oid <= cursor:
                        continue
                    cursor = oid
                    ts = observation_time(row)
                    epc = str(row['epc']).strip().upper()
                    if epc and started_at <= ts <= time.time() + 2:
                        buffers[epc].append((ts, oid, row))
                        last_seen[epc] = max(ts, last_seen.get(epc, ts))
                if cursor >= latest:
                    caught_up = True
                    break
                if cursor == before:
                    raise RuntimeError('Observation cursor is not advancing')
            now = time.time()
            # Prune even during backlog; tolerate out-of-order timestamps.
            end = now - DELIVERY_GRACE
            cutoff = end - predictor.window_seconds
            for epc in list(buffers):
                if now - last_seen[epc] >= presence_seconds:
                    buffers.pop(epc, None)
                    last_seen.pop(epc, None)
                    last_voted.pop(epc, None)
                    predictor.reset(epc)
                    continue
                buffers[epc] = deque(x for x in buffers[epc] if x[0] >= cutoff)
            if caught_up and time.monotonic() >= next_prediction:
                snapshot = []
                for epc in sorted(buffers):
                    entries = sorted((x for x in buffers[epc] if x[0] <= end),
                                     key=lambda x: (x[0], x[1]))
                    readings = [x[2] for x in entries]
                    newest_id = max((x[1] for x in entries), default=-1)
                    if newest_id > last_voted.get(epc, -1):
                        raw, stable, source = predictor.predict_window(epc, readings, now)
                        last_voted[epc] = newest_id
                    else:
                        # Overlapping windows must not vote repeatedly on identical data.
                        stable = predictor.smooth(epc, 'UNKNOWN', now)
                        raw, source = 'UNKNOWN', 'no fresh readings'
                    if stable != 'UNKNOWN' and raw != stable:
                        source += ' | retaining confirmed zone'
                    snapshot.append({'epc': epc, 'zone': stable, 'raw_zone': raw,
                                     'reads': len(readings), 'source': source,
                                     'observed_at': datetime.fromtimestamp(last_seen[epc], timezone.utc).isoformat()})
                    print(f'{epc} | reads={len(readings):3d} | RAW={raw:7s} | STABLE={stable:7s} | {source}', flush=True)
                publish_snapshot(snapshot, predictor.window_seconds)
                confirmed = sum(x['zone'] in ZONES for x in snapshot)
                print(f'Detected={len(snapshot)} | Confirmed={confirmed} | Unknown={len(snapshot)-confirmed}', flush=True)
                next_prediction = time.monotonic() + PREDICTION_INTERVAL
            elif not caught_up:
                if time.monotonic() - next_prediction > max(8, 2 * predictor.window_seconds):
                    raise RuntimeError('Live processing fell behind; check observation throughput')
                continue
        except (OSError, RuntimeError, ValueError, KeyError, TypeError) as error:
            cursor = None
            next_health = 0.0
            buffers.clear()
            last_seen.clear()
            last_voted.clear()
            predictor.reset()
            try:
                publish_snapshot([], predictor.window_seconds, 'offline')
            except OSError as snapshot_error:
                print(f'Snapshot write failed: {snapshot_error}', flush=True)
            print(f'OFFLINE | {error}', flush=True)
            time.sleep(1)
        time.sleep(POLL_INTERVAL)


if __name__ == '__main__':
    parser = argparse.ArgumentParser()
    parser.add_argument('--model', type=Path, default=MODEL_PATH)
    parser.add_argument('--api', default='http://127.0.0.1:8001')
    parser.add_argument('--publish-url', help='HTTPS backend base URL for live snapshots')
    parser.add_argument('--min-score', type=float, default=0.45)
    parser.add_argument('--presence-seconds', type=float, default=4.0)
    args = parser.parse_args()
    if not 0 <= args.min_score <= 1 or not np.isfinite(args.presence_seconds) or args.presence_seconds <= 0:
        parser.error('Score must be 0–1 and presence seconds must be positive and finite')
    predictor = ZonePredictor(args.model, args.min_score)
    if args.publish_url:
        key = os.environ.get('RTLS_PUBLISH_KEY', '').strip()
        if not key or not args.publish_url.startswith('https://'):
            parser.error('--publish-url requires HTTPS and RTLS_PUBLISH_KEY in your environment')
        cloud_publisher = CloudPublisher(args.publish_url, key)
    try:
        run_live(predictor, args.api, args.presence_seconds)
    except KeyboardInterrupt:
        print('\nLive RTLS stopped.')
    finally:
        publish_snapshot([], predictor.window_seconds, 'offline')
        if cloud_publisher is not None:
            cloud_publisher.close()
