import unittest
import numpy as np
import pandas as pd
from cfb.backtest import (HALF_LIFE_DAYS, MARGIN_ALPHA, RATING_COLUMNS, TOTAL_ALPHA,
                          _against_the_number, _fit_scores, rating_features)


def season_of_games(season, start, count=120, teams=6):
    rows = []
    for i in range(count):
        rows.append(dict(game_id=season * 1000 + i, season=season,
                         kickoff=pd.Timestamp(start, tz='UTC') + pd.Timedelta(days=i // 2),
                         home_id=i % teams, away_id=(i + 1) % teams, neutral_site=False,
                         home_points=24 + i % 10, away_points=17 + i % 7))
    return pd.DataFrame(rows)


class TemporalTests(unittest.TestCase):
    def test_future_scores_cannot_change_earlier_features(self):
        rows=[]
        for i in range(110):
            rows.append(dict(game_id=i,season=2024,kickoff=pd.Timestamp('2024-01-01',tz='UTC')+pd.Timedelta(days=i//2),home_id=i%4,away_id=(i+1)%4,neutral_site=False,home_points=24+i%10,away_points=17+i%7))
        games=pd.DataFrame(rows)
        original=rating_features(games)
        targeted=rating_features(games,prediction_ids={108})
        pd.testing.assert_frame_equal(original[original.game_id==108].reset_index(drop=True),targeted.reset_index(drop=True))
        changed=games.copy()
        changed.loc[changed.game_id>=108,'home_points']=99
        after=rating_features(changed)
        cols=['game_id','margin_rating','total_rating']
        pd.testing.assert_frame_equal(original[cols],after[cols])
        self.assertTrue(len(original)>0)


class RatingConfigurationTests(unittest.TestCase):
    def test_margin_and_total_use_separate_regularization(self):
        # A shared alpha cannot suit both; margin is a difference, total a sum.
        self.assertLess(MARGIN_ALPHA, TOTAL_ALPHA)

    def test_recency_decays_within_a_season(self):
        # The previous season-step decay weighted week 1 and week 13 identically.
        games = season_of_games(2024, '2024-01-01')
        early = games.copy()
        late = games.copy()
        # Move the same scoreline from the start of the window to just before the
        # prediction date; a day-level decay must notice, a season step cannot.
        early.loc[early.index[:6], 'home_points'] = 70
        late.loc[late.index[100:106], 'home_points'] = 70
        a = rating_features(early).set_index('game_id').margin_rating
        b = rating_features(late).set_index('game_id').margin_rating
        shared = a.index.intersection(b.index)
        self.assertTrue((a[shared] - b[shared]).abs().max() > 1e-6)
        self.assertGreater(HALF_LIFE_DAYS, 0)

    def test_empty_history_returns_the_shaped_frame(self):
        games = season_of_games(2024, '2024-01-01', count=4)
        result = rating_features(games)
        self.assertEqual(len(result), 0)
        self.assertEqual(list(result.columns), RATING_COLUMNS)

    def test_lookback_window_excludes_distant_seasons(self):
        old = season_of_games(2019, '2019-01-01')
        new = season_of_games(2024, '2024-01-01')
        with_old = rating_features(pd.concat([old, new], ignore_index=True))
        without = rating_features(new)
        cols = ['game_id', 'margin_rating', 'total_rating']
        merged = with_old[cols].merge(without[cols], on='game_id', suffixes=('_a', '_b'))
        self.assertTrue(len(merged) > 0)
        np.testing.assert_allclose(merged.margin_rating_a, merged.margin_rating_b, atol=1e-9)


if __name__=='__main__': unittest.main()


class AgainstTheNumberTest(unittest.TestCase):
    """The betting record is the benchmark a product decision rests on."""

    def _frame(self, rows):
        return pd.DataFrame(rows, columns=['pred', 'line', 'actual'])

    def test_counts_wins_losses_and_pushes_from_the_side_the_model_takes(self):
        # model over the line -> needs actual above it; under -> needs below.
        frame = self._frame([(7.0, 3.0, 10.0),   # took home -3, won by 10: win
                             (7.0, 3.0, 1.0),    # took home -3, won by 1: loss
                             (1.0, 3.0, 0.0),    # took away +3: win
                             (1.0, 3.0, 3.0)])   # landed on the number: push
        record = _against_the_number(frame, 'pred', 'line', 'actual')
        self.assertEqual((record['wins'], record['losses'], record['pushes']), (2, 1, 1))
        self.assertAlmostEqual(record['hit_rate'], 2 / 3)

    def test_pushes_are_excluded_from_the_hit_rate(self):
        frame = self._frame([(7.0, 3.0, 3.0), (7.0, 3.0, 3.0), (7.0, 3.0, 9.0)])
        record = _against_the_number(frame, 'pred', 'line', 'actual')
        self.assertEqual(record['pushes'], 2)
        self.assertEqual(record['hit_rate'], 1.0)

    def test_vig_is_the_bar_not_fifty_percent(self):
        # 51% beats a coin flip and still loses money at -110.
        frame = self._frame([(7.0, 3.0, 10.0)] * 51 + [(7.0, 3.0, 1.0)] * 49)
        record = _against_the_number(frame, 'pred', 'line', 'actual')
        self.assertAlmostEqual(record['hit_rate'], 0.51)
        self.assertFalse(record['clears_vig'])

    def test_no_decided_bets_reports_no_hit_rate_rather_than_dividing_by_zero(self):
        record = _against_the_number(self._frame([(7.0, 3.0, 3.0)]), 'pred', 'line', 'actual')
        self.assertIsNone(record['hit_rate'])
        self.assertFalse(record['clears_vig'])


class TurnoverAdjustmentTest(unittest.TestCase):
    """Ratings fit on luck-stripped scores; the prediction target stays actual."""

    def _games(self, turnover_margin):
        return pd.DataFrame([{'game_id': 1, 'season': 2024, 'kickoff': pd.Timestamp('2024-09-07', tz='UTC'),
                              'home_id': 10, 'away_id': 20, 'neutral_site': False,
                              'home_points': 31.0, 'away_points': 17.0}]), \
               pd.Series({1: turnover_margin}, dtype=float)

    def test_total_is_preserved_and_margin_is_shrunk(self):
        games, margins = self._games(2.0)  # home won the turnover battle by two
        home, away = _fit_scores(games, margins, 2.0)
        self.assertAlmostEqual(home[0] + away[0], 48.0)   # total untouched
        self.assertAlmostEqual(home[0] - away[0], 14.0 - 4.0)  # 2 turnovers * 2.0 points

    def test_adjustment_reverses_sign_with_the_turnover_margin(self):
        games, margins = self._games(-3.0)  # home won despite losing the turnover battle
        home, away = _fit_scores(games, margins, 2.0)
        # losing the turnover battle and still winning means the rating should credit MORE
        self.assertAlmostEqual(home[0] - away[0], 14.0 + 6.0)

    def test_missing_turnover_record_leaves_the_game_untouched(self):
        # a gap in the stats feed must degrade the rating, never drop or corrupt the game
        games, _ = self._games(2.0)
        home, away = _fit_scores(games, pd.Series(dtype=float), 2.0)
        self.assertAlmostEqual(home[0], 31.0)
        self.assertAlmostEqual(away[0], 17.0)

    def test_no_margins_or_zero_points_is_the_unadjusted_baseline(self):
        games, margins = self._games(2.0)
        for args in [(None, 2.0), (margins, 0.0)]:
            home, away = _fit_scores(games, *args)
            self.assertAlmostEqual(home[0], 31.0)
            self.assertAlmostEqual(away[0], 17.0)

    def test_rating_features_target_stays_the_actual_margin(self):
        # the adjustment must never leak into what the model is scored against
        rows = []
        for i in range(60):
            rows.append({'game_id': i, 'season': 2024,
                         'kickoff': pd.Timestamp('2024-09-07', tz='UTC') + pd.Timedelta(days=i // 6),
                         'home_id': 10 + (i % 5), 'away_id': 20 + (i % 7),
                         'neutral_site': False, 'home_points': 30.0, 'away_points': 20.0})
        games = pd.DataFrame(rows)
        margins = pd.Series({i: 3.0 for i in range(60)}, dtype=float)
        out = rating_features(games, margins=margins, turnover_points=2.0)
        if not out.empty:
            self.assertTrue((out.margin == 10.0).all())


class UnplayedGamesExcludedFromHistoryTest(unittest.TestCase):
    """Forecasting appends unplayed games; they must never train the ratings."""

    def _slate(self, n, start='2024-09-07'):
        rows = []
        for i in range(n):
            rows.append({'game_id': i, 'season': 2024,
                         'kickoff': pd.Timestamp(start, tz='UTC') + pd.Timedelta(days=i // 8),
                         'home_id': 10 + (i % 9), 'away_id': 40 + (i % 11),
                         'neutral_site': False, 'home_points': 28.0, 'away_points': 17.0})
        return pd.DataFrame(rows)

    def test_an_unplayed_earlier_game_does_not_poison_a_later_forecast(self):
        played = self._slate(160)
        unplayed = pd.DataFrame([
            {'game_id': 900, 'season': 2024, 'kickoff': pd.Timestamp('2024-11-01', tz='UTC'),
             'home_id': 10, 'away_id': 40, 'neutral_site': False,
             'home_points': float('nan'), 'away_points': float('nan')},
            {'game_id': 901, 'season': 2024, 'kickoff': pd.Timestamp('2024-11-08', tz='UTC'),
             'home_id': 11, 'away_id': 41, 'neutral_site': False,
             'home_points': float('nan'), 'away_points': float('nan')}])
        frame = pd.concat([played, unplayed], ignore_index=True)
        out = rating_features(frame, prediction_ids={900, 901})
        self.assertEqual(set(out.game_id), {900, 901})
        # the later forecast must be finite despite an unplayed game sitting
        # in its date history
        later = out[out.game_id == 901]
        self.assertTrue(np.isfinite(later.margin_rating.to_numpy()).all())
        self.assertTrue(np.isfinite(later.total_rating.to_numpy()).all())
