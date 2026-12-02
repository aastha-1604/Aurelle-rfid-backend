"""Aurelle RTLS: train and compare session-held-out zone classifiers.
Run from project root: python ML/rtls_train.py
Optional: python ML/rtls_train.py --csv data/rtls_calibration.csv
No existing demand forecasting model is changed.
"""
import argparse
import json
from pathlib import Path
import platform

import joblib
import numpy as np
import pandas as pd
import sklearn
import xgboost
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import accuracy_score, f1_score, confusion_matrix, classification_report
from sklearn.neighbors import KNeighborsClassifier, NearestCentroid
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler, LabelEncoder
from sklearn.svm import SVC
from xgboost import XGBClassifier

ZONES = ['EAST', 'NORTH', 'SOUTH', 'WEST']
WINDOW_SECONDS = 3.0
MIN_READS = 3
SEED = 42
FEATURES = ['rssi_mean', 'rssi_std', 'rssi_min', 'rssi_max', 'rssi_median',
            'rssi_q25', 'rssi_q75', 'rssi_range', 'freq_slope',
            'freq_residual_std', 'rssi_low_delta', 'rssi_mid_delta',
            'rssi_high_delta']


def extract_features(observations):
    """DataFrame or list of dicts with rssi and frequency (SDK units).
    Returns feature dict, or None if the window has insufficient valid readings.
    Use the same function and window length during live inference.
    """
    d = pd.DataFrame(observations)
    if len(d) < MIN_READS or not {'rssi', 'frequency'}.issubset(d.columns):
        return None
    a = d[['rssi', 'frequency']].apply(pd.to_numeric, errors='coerce').to_numpy(float)
    a = a[np.isfinite(a).all(axis=1)]
    if len(a) < MIN_READS:
        return None
    r, f = a[:, 0], a[:, 1] / 1000.0  # SDK data in kHz; convert to MHz
    mean = r.mean()
    centered = f - f.mean()
    denom = np.dot(centered, centered)
    slope = np.dot(centered, r - mean) / denom if denom > 2.0 else 0.0
    residual = r - mean - slope * centered
    bands = [f < 911, (f >= 911) & (f < 919), f >= 919]
    deltas = [float(r[b].mean() - mean) if b.any() else 0.0 for b in bands]
    values = [mean, r.std(), r.min(), r.max(), np.median(r),
              np.quantile(r, .25), np.quantile(r, .75), np.ptp(r),
              slope, residual.std(), *deltas]
    return dict(zip(FEATURES, map(float, values)))


def load_windows(csv_path):
    d = pd.read_csv(csv_path, dtype={'epc': str, 'session_id': str, 'capture_id': str})
    required = {'epc', 'session_id', 'capture_id', 'timestamp', 'rssi', 'frequency', 'zone'}
    if not required.issubset(d.columns) or d.empty:
        raise ValueError('CSV is empty or missing required columns: ' + str(required - set(d.columns)))
    d['timestamp'] = pd.to_datetime(d.timestamp, utc=True, errors='coerce')
    d['epc'] = d.epc.str.strip().str.upper()
    d['zone'] = d.zone.str.strip().str.upper()
    if d[list(required)].isna().any().any() or not d.zone.isin(ZONES).all():
        raise ValueError('Invalid or missing calibration fields; inspect CSV before training.')
    d = d.sort_values('timestamp')
    rows = []
    for capture, g in d.groupby('capture_id', sort=False):
        if any(g[c].nunique() != 1 for c in ['epc', 'session_id', 'zone']):
            raise ValueError(f'Mixed labels in capture {capture}')
        # Non-overlapping windows, never mix captures or sessions.
        seconds = (g.timestamp - g.timestamp.iloc[0]).dt.total_seconds()
        for _, w in g.groupby(np.floor(seconds / WINDOW_SECONDS).astype(int)):
            features = extract_features(w)
            if features is not None:
                rows.append({**features, 'epc': g.epc.iloc[0], 'zone': g.zone.iloc[0],
                             'session_id': g.session_id.iloc[0], 'capture_id': capture,
                             'timestamp': w.timestamp.iloc[0]})
    if not rows:
        raise ValueError('No usable windows.')
    windows = pd.DataFrame(rows)
    session_zones = windows.groupby(['epc','session_id']).zone.nunique()
    if (session_zones != 4).any():
        raise ValueError('At least one session lacks usable windows in all four zones.')
    if (windows.groupby('epc').session_id.nunique() < 2).any():
        raise ValueError('Every tag needs at least two independent sessions for this evaluation.')
    print(f'Raw observations: {len(d):,} | Tags: {d.epc.nunique()} | Sessions: {d.session_id.nunique()} | Captures: {d.capture_id.nunique()}')
    print(f'Usable {WINDOW_SECONDS:g}s windows: {len(windows):,}')
    return d, windows


def make_model(name):
    if name == 'KNN':
        return make_pipeline(StandardScaler(), KNeighborsClassifier(n_neighbors=5, weights='distance'))
    if name == 'SVM':
        return make_pipeline(StandardScaler(), SVC(C=3, gamma='scale', class_weight='balanced'))
    if name == 'SVM_regularized':
        return make_pipeline(StandardScaler(), SVC(C=0.5, gamma='scale', class_weight='balanced'))
    if name == 'RandomForest':
        return RandomForestClassifier(n_estimators=180, max_depth=10, min_samples_leaf=3,
                                      class_weight='balanced', random_state=SEED, n_jobs=2)
    if name == 'XGBoost':
        return XGBClassifier(n_estimators=130, max_depth=3, learning_rate=.07,
                             subsample=.85, colsample_bytree=.85, objective='multi:softprob',
                             num_class=4, eval_metric='mlogloss', n_jobs=2, random_state=SEED)
    if name == 'Centroid':
        return make_pipeline(StandardScaler(), NearestCentroid())
    raise ValueError(name)


def fit_model(name, train, encoder):
    model = make_model(name)
    model.fit(train[FEATURES], encoder.transform(train.zone))
    return model


def predict_model(model, frame, encoder):
    return encoder.inverse_transform(np.asarray(model.predict(frame[FEATURES]), dtype=int))


def fit_tag_models(name, train, encoder):
    return {epc: fit_model(name, g, encoder) for epc, g in train.groupby('epc')}


def predict_tags(models, frame, encoder):
    result = pd.Series(index=frame.index, dtype=object)
    for epc, g in frame.groupby('epc'):
        result.loc[g.index] = predict_model(models[epc], g, encoder)
    return result.loc[frame.index].to_numpy()


def session_folds(w):
    # Split chronologically per tag. Fold 0 gets first (and third) session;
    # fold 1 gets second. Both folds have every tag, no shared sessions.
    mapping = {}
    for epc, g in w.groupby('epc'):
        order = g.groupby('session_id').timestamp.min().sort_values().index
        for i, session in enumerate(order):
            mapping[(epc, session)] = i % 2
    return np.array([mapping[(e, s)] for e, s in zip(w.epc, w.session_id)])


def score(w, pred):
    q = w[['epc', 'session_id', 'capture_id', 'zone']].copy()
    q['prediction'] = pred
    # Majority vote within a whole capture is diagnostic, not instant accuracy.
    cap = q.groupby('capture_id').agg(zone=('zone','first'),
          prediction=('prediction', lambda p: p.value_counts().index[0]))
    return {'window_accuracy': float(accuracy_score(q.zone, pred)),
            'macro_f1': float(f1_score(q.zone, pred, labels=ZONES, average='macro', zero_division=0)),
            'capture_vote_accuracy': float(accuracy_score(cap.zone, cap.prediction))}


def main():
    root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser()
    parser.add_argument('--csv', type=Path)
    parser.add_argument('--out', type=Path, default=root / 'ML' / 'models')
    args = parser.parse_args()
    if args.csv is None:
        paths = [root/'data'/'rtls_calibration.csv', root/'ML'/'data'/'rtls_calibration.csv']
        candidates = [p for p in paths if p.is_file()]
        if not candidates:
            parser.error('Calibration CSV not found. Specify --csv PATH.')
        args.csv = max(candidates, key=lambda p: p.stat().st_size)
    print('Dataset:', args.csv.resolve(), flush=True)
    raw, w = load_windows(args.csv)
    w = w.reset_index(drop=True)
    encoder = LabelEncoder().fit(ZONES)
    fold = session_folds(w)
    candidates = [('global', n) for n in ['KNN','SVM','SVM_regularized','RandomForest','XGBoost','Centroid']]
    candidates += [('tag_specific', n) for n in ['KNN','SVM','SVM_regularized','Centroid']]
    results, predictions = {}, {}
    for scope, name in candidates:
        key = f'{scope}_{name}'
        pred = np.empty(len(w), dtype=object)
        for test_fold in (0,1):
            train, test = w.loc[fold != test_fold], w.loc[fold == test_fold]
            assert set(train.session_id).isdisjoint(test.session_id)
            if scope == 'global':
                pred[test.index] = predict_model(fit_model(name, train, encoder), test, encoder)
            else:
                pred[test.index] = predict_tags(fit_tag_models(name, train, encoder), test, encoder)
        results[key] = score(w, pred)
        predictions[key] = pred
        print(f'{key:29s} Accuracy {results[key]["window_accuracy"]:.2%} | F1 {results[key]["macro_f1"]:.3f} | Capture vote {results[key]["capture_vote_accuracy"]:.2%}', flush=True)
    # Model selection is exploratory: no independent final test is available.
    global_best = max((k for k in results if k.startswith('global_')), key=lambda k: results[k]['macro_f1'])
    tag_best = max((k for k in results if k.startswith('tag_specific_')), key=lambda k: results[k]['macro_f1'])
    best = max([global_best, tag_best], key=lambda k: results[k]['macro_f1'])
    selected = predictions[best]
    out = args.out
    out.mkdir(parents=True, exist_ok=True)
    pd.DataFrame.from_dict(results, orient='index').rename_axis('model').to_csv(out/'rtls_model_comparison.csv')
    diagnostics = w[['epc','session_id','capture_id','zone']].copy()
    diagnostics['predicted_zone'] = selected
    diagnostics['correct'] = diagnostics.zone == diagnostics.predicted_zone
    diagnostics.groupby('epc').correct.agg(['size','mean']).rename(columns={'size':'windows','mean':'accuracy'}).to_csv(out/'rtls_per_tag_metrics.csv')
    pd.DataFrame(confusion_matrix(w.zone, selected, labels=ZONES), index=ZONES, columns=ZONES).to_csv(out/'rtls_confusion_matrix.csv')
    metrics = {'observations':len(raw),'tags':int(raw.epc.nunique()),'sessions':int(raw.session_id.nunique()),
               'captures':int(raw.capture_id.nunique()),'windows':len(w),'window_seconds':WINDOW_SECONDS,
               'minimum_reads':MIN_READS,'evaluation':'Two-fold session-disjoint validation on known tags; model selection on same folds; no independent multi-tag test.',
               'selected_model':best,'global_model':global_best,'tag_specific_model':tag_best,
               'models':results,'selected_classification_report':classification_report(w.zone,selected,labels=ZONES,output_dict=True,zero_division=0),
               'versions':{'python':platform.python_version(),'sklearn':sklearn.__version__,'xgboost':xgboost.__version__,'numpy':np.__version__}}
    (out/'rtls_metrics.json').write_text(json.dumps(metrics,indent=2),encoding='utf-8')
    # Refit selected families on all calibration data only AFTER evaluation.
    bundle = {'schema_version':1,'features':FEATURES,'window_seconds':WINDOW_SECONDS,'minimum_reads':MIN_READS,
              'zones':ZONES,'encoder':encoder,'selected_model':best,'global_model_name':global_best,
              'tag_model_name':tag_best,'global_model':fit_model(global_best.removeprefix('global_'),w,encoder),
              'tag_models':fit_tag_models(tag_best.removeprefix('tag_specific_'),w,encoder),
              'prefer_tag_models':best.startswith('tag_specific_'),'versions':metrics['versions']}
    joblib.dump(bundle, out/'rtls_zone_model.joblib', compress=3)
    print('\nSelected:', best, '| Accuracy:', f'{results[best]["window_accuracy"]:.2%}')
    print('Saved RTLS files to:', out.resolve())
    print('No independent multi-tag verification yet. Do not interpret this as final live accuracy.')


if __name__ == '__main__':
    main()
