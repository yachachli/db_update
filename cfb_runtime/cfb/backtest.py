"""Walk-forward baseline using jointly estimated offensive/defensive ratings.

Score-based first baseline, not the eventual passing/rushing efficiency model.
Ratings are refitted using only games from earlier UTC dates. The supervised
mapping is trained only on previous seasons' walk-forward feature rows.

Ratings are fitted on turnover-adjusted scores. A net turnover is worth 5.60
points of margin but only 8.8% of turnover margin carries forward, so raw scores
encode a large amount of luck as if it were team strength. Stripping part of it
sharpens the ratings; see RESULTS.md for the measured effect and the chosen
coefficient. The prediction target stays the actual margin.

Margin and total are read off two separately regularized fits. Margin is a
difference of four coefficients, where shrinkage pulls every matchup toward a
coin flip; total is a sum, which benefits from much heavier shrinkage. Sharing
one alpha forced a compromise that was wrong for both. Recency decays on days
rather than whole seasons, so a week-13 game no longer counts the same as a
week-1 game within the same season. See RESULTS.md for the measured effect.
"""
import json
from datetime import datetime, timezone
import numpy as np
import pandas as pd
from scipy.sparse import csr_matrix
from sklearn.linear_model import Ridge
from sklearn.metrics import mean_absolute_error, mean_squared_error
from cfb.data import ROOT, connect

MARGIN_ALPHA = 0.2
TOTAL_ALPHA = 20.0
# Points of margin removed per net turnover when fitting ratings. The full
# turnover value is 5.60 and 91% of it is unrepeatable, but turnover generation
# carries some skill, so stripping everything overshoots. 2.0 was selected on
# 2022-2025 and confirmed on a held-out 2026; the optimum is broad and flat.
TURNOVER_POINTS = 2.0
HALF_LIFE_DAYS = 240.0
LOOKBACK_SEASONS = 3
MIN_PAST_GAMES = 100
RATING_COLUMNS = ['game_id', 'season', 'kickoff', 'margin_rating', 'total_rating',
                  'home_field', 'margin', 'total']
RATING_CONFIG = {'margin_alpha': MARGIN_ALPHA, 'total_alpha': TOTAL_ALPHA,
                 'half_life_days': HALF_LIFE_DAYS, 'lookback_seasons': LOOKBACK_SEASONS,
                 'turnover_points': TURNOVER_POINTS,
                 'decay': 'exponential on days before the prediction date',
                 'training_cutoff': 'prior UTC date'}

TURNOVER_QUERY = '''WITH stat AS (
    SELECT game_id, team_id,
      (SELECT s->>'stat' FROM jsonb_array_elements(payload->'stats') s
        WHERE s->>'category' = 'turnovers')::numeric AS giveaways
    FROM cfb_model_v1.team_game_stats WHERE payload->'stats' IS NOT NULL)
  SELECT g.game_id, a.giveaways - h.giveaways AS turnover_margin
  FROM cfb_model_v1.games g
  JOIN stat h ON h.game_id = g.game_id AND h.team_id = g.home_id
  JOIN stat a ON a.game_id = g.game_id AND a.team_id = g.away_id
  WHERE h.giveaways IS NOT NULL AND a.giveaways IS NOT NULL'''


def turnover_margins():
    """Net turnovers from the home team's perspective, keyed by game.

    A team's 'turnovers' stat is what it gave away, so the home margin is the
    away team's giveaways minus the home team's.
    """
    with connect() as conn:
        rows = conn.execute(TURNOVER_QUERY).fetchall()
    frame = pd.DataFrame(rows, columns=['game_id', 'turnover_margin'])
    return frame.set_index('game_id').turnover_margin.astype(float)


def _fit_scores(games, margins, points):
    """Scores used to FIT ratings, with luck stripped. Totals are untouched.

    Games with no turnover record keep their actual scores rather than being
    dropped, so a gap in the stats feed degrades the rating instead of the slate.
    """
    home = games.home_points.to_numpy(float)
    away = games.away_points.to_numpy(float)
    if margins is None or not points:
        return home, away
    net = games.game_id.map(margins).to_numpy(dtype=float)
    adjusted = np.where(np.isnan(net), 0.0, points * np.nan_to_num(net))
    total, margin = home + away, (home - away) - adjusted
    return (total + margin) / 2.0, (total - margin) / 2.0


def _design(past, lookup, n, day, half_life_days):
    """Two scoring rows per game: each team's points, its opponent's defense, signed HFA."""
    m = len(past)
    home = past.home_id.map(lookup).to_numpy()
    away = past.away_id.map(lookup).to_numpy()
    field = np.where(past.neutral_site.to_numpy(), 0.0, 1.0)
    index = np.arange(m)
    rows = np.concatenate([index, index, index, index + m, index + m, index + m])
    cols = np.concatenate([home, n + away, np.full(m, 2 * n), away, n + home, np.full(m, 2 * n)])
    vals = np.concatenate([np.ones(m), np.ones(m), field, np.ones(m), np.ones(m), -field])
    x = csr_matrix((vals, (rows, cols)), shape=(2 * m, 2 * n + 1))
    y = np.concatenate([past.fit_home.to_numpy(float), past.fit_away.to_numpy(float)])
    age = np.array([(day - d).days for d in past.date], dtype=float)
    weight = 0.5 ** (age / half_life_days)
    return x, y, np.concatenate([weight, weight])


def rating_features(games, prediction_ids=None, margin_alpha=MARGIN_ALPHA,
                    total_alpha=TOTAL_ALPHA, half_life_days=HALF_LIFE_DAYS,
                    lookback_seasons=LOOKBACK_SEASONS, margins=None,
                    turnover_points=TURNOVER_POINTS):
    ids = sorted(set(games.home_id) | set(games.away_id))
    lookup = {t: i for i, t in enumerate(ids)}
    n = len(ids)
    records = []
    games = games.sort_values('kickoff').copy()
    games['date'] = pd.to_datetime(games.kickoff, utc=True).dt.date
    games['fit_home'], games['fit_away'] = _fit_scores(games, margins, turnover_points)
    for day, slate in games.groupby('date', sort=True):
        if prediction_ids is not None and not slate.game_id.isin(prediction_ids).any():
            continue
        if prediction_ids is not None:
            slate = slate[slate.game_id.isin(prediction_ids)]
        year = int(slate.season.max())
        past = games[(games.date < day) & (games.season >= year - lookback_seasons)]
        # Forecasting a slate appends unplayed games to the frame, and an
        # earlier unplayed game would otherwise land in a later game's history
        # and fit the ratings on NaN scores. Ratings only ever learn from games
        # that have been played.
        past = past[past.fit_home.notna() & past.fit_away.notna()]
        if len(past) < MIN_PAST_GAMES:
            continue
        x, y, weights = _design(past, lookup, n, day, half_life_days)
        fits = {}
        for name, alpha in (('margin', margin_alpha), ('total', total_alpha)):
            model = Ridge(alpha=alpha, solver='lsqr', tol=1e-8).fit(x, y, sample_weight=weights)
            fits[name] = (model.coef_, float(model.intercept_))
        for r in slate.itertuples():
            hi, ai = lookup[r.home_id], lookup[r.away_id]
            field = 0 if r.neutral_site else 1
            scored = {}
            for name, (coef, intercept) in fits.items():
                home = intercept + coef[hi] + coef[n + ai] + field * coef[-1]
                away = intercept + coef[ai] + coef[n + hi] - field * coef[-1]
                scored[name] = (home, away)
            records.append({'game_id': r.game_id, 'season': r.season, 'kickoff': r.kickoff,
                            'margin_rating': scored['margin'][0] - scored['margin'][1],
                            'total_rating': scored['total'][0] + scored['total'][1],
                            'home_field': field,
                            'margin': r.home_points - r.away_points,
                            'total': r.home_points + r.away_points})
    # A shaped empty frame keeps downstream merges working before enough history
    # exists, so callers reach their own insufficient-history path instead of KeyError.
    return pd.DataFrame(records, columns=RATING_COLUMNS)


BREAK_EVEN = 0.5238  # -110 vig


def _against_the_number(graded, prediction, line, actual):
    """Record from backing the model wherever it disagrees with the posted number.

    This is the only benchmark a product decision can be made from: MAE can
    improve while the betting record stays under water, which is exactly what
    this model does. Reported on every run so the comparison cannot lapse.
    """
    edge = graded[prediction].to_numpy(float) - graded[line].to_numpy(float)
    against = graded[actual].to_numpy(float) - graded[line].to_numpy(float)
    push = against == 0
    won = np.where(edge > 0, against > 0, against < 0) & ~push
    wins, losses = int(won.sum()), int((~won & ~push).sum())
    decided = wins + losses
    hit_rate = wins / decided if decided else None
    return {'wins': wins, 'losses': losses, 'pushes': int(push.sum()),
            'hit_rate': hit_rate, 'break_even': BREAK_EVEN,
            'clears_vig': bool(hit_rate is not None and hit_rate > BREAK_EVEN)}


def market_consensus(game_ids=None):
    """Median closing spread/total per game. Home-perspective margin; the benchmark."""
    query = '''SELECT game_id, percentile_cont(0.5) WITHIN GROUP (ORDER BY spread) spread,
        percentile_cont(0.5) WITHIN GROUP (ORDER BY over_under) total
        FROM cfb_model_v1.betting_lines GROUP BY game_id'''
    with connect() as conn:
        rows = conn.execute(query).fetchall()
    frame = pd.DataFrame(rows, columns=['game_id', 'spread', 'total_line'])
    frame['market_margin'] = -frame.spread
    if game_ids is not None:
        frame = frame[frame.game_id.isin(set(game_ids))]
    return frame


def run(test_year=2025):
    with connect() as conn:
        rows = conn.execute("SELECT game_id,season,kickoff,home_id,away_id,neutral_site,home_points,away_points FROM cfb_model_v1.games WHERE completed AND home_points IS NOT NULL AND away_points IS NOT NULL AND home_classification='fbs' AND away_classification='fbs' AND season <= %s ORDER BY kickoff", (test_year,)).fetchall()
    games = pd.DataFrame(rows,columns=['game_id','season','kickoff','home_id','away_id','neutral_site','home_points','away_points'])
    if games.empty:
        raise ValueError('No completed FBS games ingested')
    frame = rating_features(games, margins=turnover_margins())
    train,test = frame[frame.season < test_year],frame[frame.season == test_year].copy()
    if len(train)<100 or test.empty:
        raise ValueError('Insufficient chronological training/test data')
    cols=['margin_rating','total_rating','home_field']
    metrics={'train_games':len(train),'test_games':len(test),'test_season':test_year,'scope':'FBS versus FBS; score-only opponent-adjusted baseline; no betting performance claim'}
    for target in ['margin','total']:
        model=Ridge(alpha=10).fit(train[cols],train[target])
        test['pred_'+target]=model.predict(test[cols])
        metrics[target+'_mae']=float(mean_absolute_error(test[target],test['pred_'+target]))
        metrics[target+'_rmse']=float(np.sqrt(mean_squared_error(test[target],test['pred_'+target])))
        metrics[target+'_constant_baseline_mae']=float(mean_absolute_error(test[target],np.repeat(train[target].mean(),len(test))))
    metrics['winner_accuracy']=float(((test.pred_margin>0)==(test.margin>0)).mean())
    # The closing line is the standard any game model is actually judged against.
    market = market_consensus(test.game_id).dropna(subset=['market_margin'])
    if not market.empty:
        graded = test.merge(market, on='game_id')
        metrics['market_benchmark'] = {
            'games_with_line': len(graded),
            'market_margin_mae': float(mean_absolute_error(graded.margin, graded.market_margin)),
            'market_winner_accuracy': float(((graded.market_margin > 0) == (graded.margin > 0)).mean()),
            'model_margin_mae_same_games': float(mean_absolute_error(graded.margin, graded.pred_margin)),
            'spread_record': _against_the_number(graded, 'pred_margin', 'market_margin', 'margin'),
            'note': 'Model error above market error means no demonstrated betting edge.'}
        priced_total = graded.dropna(subset=['total_line'])
        if not priced_total.empty:
            metrics['market_benchmark'].update({
                'games_with_total': len(priced_total),
                'market_total_mae': float(mean_absolute_error(priced_total.total, priced_total.total_line)),
                'model_total_mae_same_games': float(mean_absolute_error(priced_total.total, priced_total.pred_total)),
                'total_record': _against_the_number(priced_total, 'pred_total', 'total_line', 'total')})
    with connect() as conn:
        run_id=conn.execute("INSERT INTO cfb_model_v1.prediction_runs(model_version,kind,configuration,metrics) VALUES (%s,%s,%s,%s) RETURNING id",('score-ridge-v1','historical_backtest',json.dumps({'test_year':test_year,**RATING_CONFIG}),json.dumps(metrics))).fetchone()[0]
        with conn.pipeline():
            for r in test.itertuples():
                cutoff=datetime.combine(r.kickoff.date(),datetime.min.time(),tzinfo=timezone.utc)
                conn.execute('INSERT INTO cfb_model_v1.game_predictions VALUES (%s,%s,%s,%s,%s,%s,%s)',(run_id,r.game_id,cutoff,r.pred_margin,r.pred_total,r.margin,r.total))
    metrics['run_id'] = run_id
    out=ROOT/'outputs'/f'run_{run_id}'; out.mkdir(parents=True,exist_ok=True)
    (out/'baseline_metrics.json').write_text(json.dumps(metrics,indent=2))
    test.to_csv(out/'baseline_predictions.csv',index=False)
    print(json.dumps(metrics,indent=2),flush=True)
