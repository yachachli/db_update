import unittest
from datetime import date
from unittest.mock import MagicMock

from nba_game_update.repeats import repeat_of, repeated_ids
from nba_game_update import pipeline


def game(gid, day, home, away, hs, as_, status='completed'):
    return dict(game_id=gid, game_date=day, home_team=home, away_team=away, home_score=hs, away_score=as_, status=status)


REAL = game('20261202_IND@ATL', date(2026, 12, 2), 'ATL', 'IND', 119, 127)
COPY = game('20261203_IND@ATL', date(2026, 12, 3), 'ATL', 'IND', 119, 127)


class RepeatTests(unittest.TestCase):
    def test_next_day_copy_with_same_final_is_a_repeat_and_original_is_kept(self):
        self.assertEqual(repeat_of(COPY, [REAL, COPY]), '20261202_IND@ATL')
        self.assertIsNone(repeat_of(REAL, [REAL, COPY]))
        self.assertEqual(repeated_ids([REAL, COPY]), {'20261203_IND@ATL'})

    def test_real_back_to_back_with_a_different_score_is_kept(self):
        second = game('20261111_OKC@POR', '2026-11-11', 'POR', 'OKC', 118, 108)
        first = game('20261110_OKC@POR', '2026-11-10', 'POR', 'OKC', 123, 103)
        self.assertEqual(repeated_ids([first, second]), set())

    def test_same_score_outside_the_window_or_unfinished_is_kept(self):
        later = game('20261206_IND@ATL', date(2026, 12, 6), 'ATL', 'IND', 119, 127)
        self.assertIsNone(repeat_of(later, [REAL]))
        self.assertIsNone(repeat_of(dict(COPY, home_score=None), [REAL]))
        self.assertIsNone(repeat_of(COPY, [dict(REAL, status='scheduled')]))

    def test_ingest_skips_the_copy_and_stores_the_rest(self):
        client = MagicMock()
        client.get_scores_for_date.return_value = [
            {'gameID': '20261203_IND@ATL', 'home': 'ATL', 'away': 'IND', 'homePts': '119', 'awayPts': '127', 'gameStatus': 'Completed', 'gameDate': '20261203'},
            {'gameID': '20261203_CLE@CHI', 'home': 'CHI', 'away': 'CLE', 'homePts': '104', 'awayPts': '116', 'gameStatus': 'Completed', 'gameDate': '20261203'},
        ]
        engine = MagicMock()
        engine.connect.return_value.__enter__.return_value.execute.return_value.mappings.return_value = [REAL]
        stored = engine.begin.return_value.__enter__.return_value
        self.assertEqual(pipeline.fetch_and_upsert_games(engine, client, '20261203'), 1)
        self.assertEqual([c.args[1]['game_id'] for c in stored.execute.call_args_list], ['20261203_CLE@CHI'])


if __name__ == '__main__':
    unittest.main()
