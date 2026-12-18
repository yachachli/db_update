import unittest

import numpy as np
import pandas as pd

from cfb.forecast import (SANITY_NO_LINE, SANITY_OK, SANITY_SUSPECT,
                          _drop_swapped_rows, american_from_decimal,
                          decimal_from_american)


class AmericanOddsTest(unittest.TestCase):
    """American odds are discontinuous at +/-100 and cannot be averaged."""

    def test_round_trip(self):
        for odds in [-650, -300, -110, -101, 101, 140, 460, 5000]:
            back = float(american_from_decimal(decimal_from_american(odds)))
            self.assertAlmostEqual(back, odds, places=6, msg=f'failed for {odds}')

    def test_even_money_maps_to_plus_one_hundred(self):
        self.assertAlmostEqual(float(decimal_from_american(100)), 1.0)
        self.assertAlmostEqual(float(american_from_decimal(1.0)), 100.0)

    def test_averaging_across_the_discontinuity_stays_a_real_price(self):
        # One book at -110, another at +110. Averaging the American numbers
        # gives 0, which converts to an infinite payout. Decimal space does not.
        payouts = decimal_from_american([-110, 110])
        consensus = float(american_from_decimal(np.median(payouts)))
        self.assertTrue(np.isfinite(consensus))
        # no real book prices inside this band
        self.assertFalse(-100 < consensus < 100)

    def test_no_output_lands_in_the_impossible_band(self):
        grid = np.concatenate([np.arange(-2000, -100), np.arange(101, 2000)])
        out = american_from_decimal(decimal_from_american(grid))
        self.assertFalse(((out > -100) & (out < 100)).any())


class SwappedBookRowTest(unittest.TestCase):
    """A row whose spread sign contradicts its own moneyline has sides reversed."""

    def _rows(self, records):
        return pd.DataFrame(records, columns=['game_id', 'provider', 'spread', 'home_moneyline'])

    def test_self_contradicting_row_is_dropped(self):
        rows = self._rows([(1, 'Bovada', -14.0, 460.0),      # favourite priced as a dog
                           (1, 'DraftKings', -14.0, -650.0)])  # coherent
        kept, dropped = _drop_swapped_rows(rows)
        self.assertEqual(dropped, 1)
        self.assertEqual(list(kept.provider), ['DraftKings'])

    def test_coherent_rows_survive_even_when_they_disagree(self):
        # Both internally consistent, but describing opposite favourites. Neither
        # is self-contradicting, so this is caught later as a sign conflict.
        rows = self._rows([(1, 'Bovada', 14.0, 460.0),
                           (1, 'DraftKings', -14.0, -650.0)])
        kept, dropped = _drop_swapped_rows(rows)
        self.assertEqual(dropped, 0)
        self.assertEqual(len(kept), 2)

    def test_pick_em_prices_are_not_treated_as_swapped(self):
        # At a one-point spread either side can legitimately be the favourite.
        rows = self._rows([(1, 'Bovada', -1.0, 105.0), (1, 'ESPN Bet', 1.0, -105.0)])
        kept, dropped = _drop_swapped_rows(rows)
        self.assertEqual(dropped, 0)

    def test_missing_moneyline_cannot_be_judged(self):
        rows = self._rows([(1, 'Bovada', -14.0, float('nan'))])
        kept, dropped = _drop_swapped_rows(rows)
        self.assertEqual(dropped, 0)
        self.assertEqual(len(kept), 1)


class SanityVocabularyTest(unittest.TestCase):
    def test_flags_match_the_nfl_endpoint_vocabulary(self):
        # The client already understands these three from fetch_nfl_game_predictions.
        self.assertEqual({SANITY_OK, SANITY_SUSPECT, SANITY_NO_LINE},
                         {'ok', 'suspect', 'no_line'})


if __name__ == '__main__':
    unittest.main()


class PipelineWiringTest(unittest.TestCase):
    """The endpoint serves stored rows, so something has to refresh them."""

    def test_forecast_runs_in_both_modes_after_lines(self):
        from cfb.pipeline import plan
        for mode in ['weekly', 'markets']:
            stages = plan(mode, 2026)['stages']
            self.assertIn('forecast', stages, mode)
            self.assertLess(stages.index('lines'), stages.index('forecast'),
                            f'{mode}: forecast must read the lines just collected')
