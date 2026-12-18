"""Forward forecasts for the upcoming slate, written for the app to read.

`backtest.run` scores games that have already been played, so its rows always
carry actuals. This module scores games that have not been played: it appends
the upcoming slate to the history frame with unknown scores, reads ratings off
the same walk-forward fit, and upserts one row per (game, model_version) into
`cfb_model_v1.game_forecasts`. The backend endpoint only reads that table; no
model code runs in the backend, matching how the NFL and MLB models publish.

What is published is a projected margin, a projected total and a calibrated
win probability. What is not published is a pick. Backing this model against
the closing number loses money on every market it could be bet into - 48.75%
against the spread, 46.1% on totals, -7.9% ROI on the moneyline - so the pick
columns are pinned to 'pass' by a CHECK constraint and `is_bettable` is false.
See RESULTS.md and migrations/015_game_forecasts.sql.
"""
import json
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from sklearn.linear_model import LogisticRegression, Ridge

from cfb.backtest import LOOKBACK_SEASONS, rating_features, turnover_margins
from cfb.data import connect

MODEL_VERSION = 'score-ridge-v1'
SECOND_STAGE_ALPHA = 10
FEATURE_COLUMNS = ['margin_rating', 'total_rating', 'home_field']
MIN_TRAINING_ROWS = 100
HORIZON_DAYS = 45
# Data-sanity values, matching nfl_model_v2.game_predictions.sanity_flag. The
# separate question of why no pick is emitted is answered structurally by the
# CHECK constraints on the pick columns, not by a string here.
SANITY_OK = 'ok'
SANITY_SUSPECT = 'suspect'
SANITY_NO_LINE = 'no_line'
# A book row whose spread sign contradicts its own home moneyline has its sides
# swapped. Below this margin a pick-em can legitimately be priced either way.
SIGN_CHECK_MIN_SPREAD = 1.5

GAME_COLUMNS = ['game_id', 'season', 'week', 'kickoff', 'home_id', 'away_id',
                'neutral_site', 'home_points', 'away_points']

HISTORY_SQL = '''SELECT game_id, season, week, kickoff, home_id, away_id, neutral_site,
    home_points, away_points FROM cfb_model_v1.games
    WHERE completed AND home_points IS NOT NULL AND away_points IS NOT NULL
      AND home_classification = 'fbs' AND away_classification = 'fbs'
      AND season >= %s ORDER BY kickoff'''

# kickoff >= now() keeps stale rows that were never marked complete out of the
# slate; without it a 2024 fixture still flagged incomplete would be forecast.
UPCOMING_SQL = '''SELECT game_id, season, week, kickoff, home_id, away_id, neutral_site
    FROM cfb_model_v1.games
    WHERE NOT completed AND home_classification = 'fbs' AND away_classification = 'fbs'
      AND kickoff >= now() AND kickoff < now() + (%s || ' days')::interval
    ORDER BY kickoff'''

UPSERT_SQL = '''INSERT INTO cfb_model_v1.game_forecasts
    (game_id, model_version, made_at, season, week, predicted_home_margin,
     predicted_total, p_home_win, predicted_winner_id, vegas_spread, vegas_total,
     vegas_home_moneyline, vegas_away_moneyline, vegas_books, sanity_flag, top_factors)
    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)
    ON CONFLICT (game_id, model_version) DO UPDATE SET
      made_at = EXCLUDED.made_at, season = EXCLUDED.season, week = EXCLUDED.week,
      predicted_home_margin = EXCLUDED.predicted_home_margin,
      predicted_total = EXCLUDED.predicted_total, p_home_win = EXCLUDED.p_home_win,
      predicted_winner_id = EXCLUDED.predicted_winner_id,
      vegas_spread = EXCLUDED.vegas_spread, vegas_total = EXCLUDED.vegas_total,
      vegas_home_moneyline = EXCLUDED.vegas_home_moneyline,
      vegas_away_moneyline = EXCLUDED.vegas_away_moneyline,
      vegas_books = EXCLUDED.vegas_books, sanity_flag = EXCLUDED.sanity_flag,
      top_factors = EXCLUDED.top_factors'''


def decimal_from_american(odds):
    """Profit multiple on a one-unit stake. -110 becomes 0.909, +150 becomes 1.5."""
    odds = np.asarray(odds, dtype=float)
    with np.errstate(divide='ignore', invalid='ignore'):
        return np.where(odds > 0, odds / 100.0, 100.0 / np.abs(odds))


def american_from_decimal(payout):
    """Inverse of `decimal_from_american`.

    American odds are discontinuous: no price exists between -100 and +100.
    Aggregating them directly is therefore meaningless, and a median across one
    book at -110 and another at +110 interpolates to 0, which converts to an
    infinite payout. Consensus prices are aggregated as decimal payouts and
    converted back here instead.
    """
    payout = np.asarray(payout, dtype=float)
    with np.errstate(divide='ignore', invalid='ignore'):
        return np.where(payout >= 1.0, payout * 100.0, -100.0 / payout)


def _drop_swapped_rows(frame):
    """Remove book rows whose sides are swapped.

    Observed in live data: for one game Bovada carried spread +14 with the home
    moneyline at +460 while DraftKings carried -14 with the home side at -650.
    One of the two has home and away reversed, and a median across them returns
    a spread of 0 with both moneylines positive, which no book could offer.
    A row contradicting itself is the detectable case, so it is dropped before
    anything is aggregated. Roughly 1% of rows, concentrated in one provider.
    """
    swapped = (frame.spread.abs() > SIGN_CHECK_MIN_SPREAD) & frame.home_moneyline.notna() & (
        ((frame.spread < 0) & (frame.home_moneyline > 0))
        | ((frame.spread > 0) & (frame.home_moneyline < 0)))
    return frame[~swapped], int(swapped.sum())


EMPTY_MARKET = ['game_id', 'vegas_spread', 'vegas_total', 'vegas_home_moneyline',
                'vegas_away_moneyline', 'vegas_books', 'market_sanity']


def market_prices(game_ids):
    """Consensus spread, total and moneyline per game, with a sanity verdict.

    Spread and total are medians, which is safe because both are continuous.
    Moneylines go through decimal space for the reason in `american_from_decimal`.
    """
    ids = [int(g) for g in game_ids]
    if not ids:
        return pd.DataFrame(columns=EMPTY_MARKET)
    with connect() as conn:
        rows = conn.execute('''SELECT game_id, provider, spread, over_under,
            home_moneyline, away_moneyline FROM cfb_model_v1.betting_lines
            WHERE game_id = ANY(%s)''', (ids,)).fetchall()
    frame = pd.DataFrame(rows, columns=['game_id', 'provider', 'spread', 'over_under',
                                        'home_moneyline', 'away_moneyline'])
    if frame.empty:
        return pd.DataFrame(columns=EMPTY_MARKET)
    for column in ['spread', 'over_under', 'home_moneyline', 'away_moneyline']:
        frame[column] = pd.to_numeric(frame[column], errors='coerce')
    frame, _ = _drop_swapped_rows(frame)
    if frame.empty:
        return pd.DataFrame(columns=EMPTY_MARKET)
    frame['home_payout'] = decimal_from_american(frame.home_moneyline)
    frame['away_payout'] = decimal_from_american(frame.away_moneyline)
    for column in ['home_payout', 'away_payout']:
        frame.loc[~np.isfinite(frame[column]), column] = np.nan
    grouped = frame.groupby('game_id').agg(
        vegas_spread=('spread', 'median'), vegas_total=('over_under', 'median'),
        home_payout=('home_payout', 'median'), away_payout=('away_payout', 'median'),
        spread_low=('spread', 'min'), spread_high=('spread', 'max'),
        vegas_books=('provider', 'nunique')).reset_index()
    for side in ['home', 'away']:
        american = american_from_decimal(grouped[f'{side}_payout'])
        grouped[f'vegas_{side}_moneyline'] = np.where(
            np.isfinite(american), np.round(american), np.nan)
    # Surviving books that still disagree on who is favoured cannot be reconciled,
    # so the game is published without market context rather than with a number
    # that is the average of two opposite claims.
    conflict = ((grouped.spread_low < 0) & (grouped.spread_high > 0)
                & (grouped.vegas_books > 1))
    grouped['market_sanity'] = np.where(conflict, SANITY_SUSPECT, SANITY_OK)
    for column in ['vegas_spread', 'vegas_total', 'vegas_home_moneyline',
                   'vegas_away_moneyline']:
        grouped.loc[conflict, column] = np.nan
    return grouped[EMPTY_MARKET]


def _frames(horizon_days):
    with connect() as conn:
        upcoming = conn.execute(UPCOMING_SQL, (str(int(horizon_days)),)).fetchall()
        if not upcoming:
            return pd.DataFrame(columns=GAME_COLUMNS), pd.DataFrame(columns=GAME_COLUMNS)
        earliest_season = min(int(row[1]) for row in upcoming) - LOOKBACK_SEASONS
        history = conn.execute(HISTORY_SQL, (earliest_season,)).fetchall()
    history = pd.DataFrame(history, columns=GAME_COLUMNS)
    future = pd.DataFrame(upcoming, columns=GAME_COLUMNS[:-2])
    future['home_points'] = np.nan
    future['away_points'] = np.nan
    return history, future[GAME_COLUMNS]


def forecast(horizon_days=HORIZON_DAYS, dry_run=False):
    """Score the upcoming slate and upsert one row per game."""
    history, future = _frames(horizon_days)
    if future.empty:
        return {'upcoming_games': 0, 'written': 0,
                'note': 'No upcoming FBS-versus-FBS fixtures inside the horizon'}
    margins = turnover_margins()
    training = rating_features(history, margins=margins)
    if len(training) < MIN_TRAINING_ROWS:
        raise ValueError('Insufficient rating history to fit the published mapping')

    combined = pd.concat([history, future], ignore_index=True)
    targets = set(int(g) for g in future.game_id)
    scored = rating_features(combined, prediction_ids=targets, margins=margins)
    if scored.empty:
        return {'upcoming_games': len(future), 'written': 0,
                'note': 'Upcoming fixtures have too little rating history to score'}

    models = {}
    for target in ['margin', 'total']:
        model = Ridge(alpha=SECOND_STAGE_ALPHA).fit(training[FEATURE_COLUMNS], training[target])
        scored['predicted_' + target] = model.predict(scored[FEATURE_COLUMNS])
        training = training.assign(**{'fitted_' + target: model.predict(training[FEATURE_COLUMNS])})
        models[target] = model
    # Win probability is read off the same mapping the backtest validated: a
    # logistic on the projected margin, fitted on history. Mean absolute
    # calibration gap was about 2 points on held-out data.
    winner = LogisticRegression(max_iter=1000).fit(
        training[['fitted_margin']], (training.margin > 0).astype(int))
    scored['p_home_win'] = winner.predict_proba(
        scored[['predicted_margin']].rename(columns={'predicted_margin': 'fitted_margin'}))[:, 1]

    scored = scored.merge(future[['game_id', 'week', 'home_id', 'away_id']], on='game_id', how='left')
    scored = scored.merge(market_prices(scored.game_id), on='game_id', how='left')
    scored['predicted_winner_id'] = np.where(scored.predicted_margin > 0,
                                             scored.home_id, scored.away_id)
    made_at = datetime.now(timezone.utc)
    rows = []
    for record in scored.itertuples():
        spread = getattr(record, 'vegas_spread', np.nan)
        sanity = getattr(record, 'market_sanity', None)
        if sanity == SANITY_SUSPECT:
            flag = SANITY_SUSPECT
        elif pd.notna(spread):
            flag = SANITY_OK
        else:
            flag = SANITY_NO_LINE
        factors = {'margin_rating': round(float(record.margin_rating), 3),
                   'total_rating': round(float(record.total_rating), 3),
                   'home_field': int(record.home_field)}
        rows.append((int(record.game_id), MODEL_VERSION, made_at, int(record.season),
                     None if pd.isna(record.week) else int(record.week),
                     # rounded at the source so every consumer sees the same
                     # number; the extra precision is noise at this error level
                     round(float(record.predicted_margin), 2),
                     round(float(record.predicted_total), 2),
                     round(float(record.p_home_win), 4),
                     int(record.predicted_winner_id),
                     None if pd.isna(spread) else float(spread),
                     _optional(record, 'vegas_total'),
                     _optional(record, 'vegas_home_moneyline', cast=int),
                     _optional(record, 'vegas_away_moneyline', cast=int),
                     _optional(record, 'vegas_books', cast=int),
                     flag, json.dumps(factors)))
    if dry_run:
        return {'upcoming_games': len(future), 'written': 0, 'would_write': len(rows),
                'model_version': MODEL_VERSION, 'dry_run': True}
    with connect() as conn:
        with conn.pipeline():
            for row in rows:
                conn.execute(UPSERT_SQL, row)
    return {'upcoming_games': len(future), 'written': len(rows),
            'model_version': MODEL_VERSION, 'made_at': made_at.isoformat(),
            'priced_games': int(scored.vegas_spread.notna().sum())
            if 'vegas_spread' in scored else 0,
            'note': 'Projections only; every pick column is pass and is_bettable is false'}


def _optional(record, name, cast=float):
    value = getattr(record, name, np.nan)
    return None if pd.isna(value) else cast(value)
