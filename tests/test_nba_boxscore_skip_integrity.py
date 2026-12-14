import os
import unittest
from datetime import date, timedelta
from unittest.mock import MagicMock, Mock, patch

from nba_game_update import boxscores
from nba_game_update.boxscores import IncompleteBoxScore, run_boxscores


def _engine(games):
    engine = MagicMock()
    conn = engine.connect.return_value.__enter__.return_value
    conn.execute.return_value.mappings.return_value = games
    return engine


def _game(gid, day, home='BOS', away='SA', score=(110, 100)):
    return dict(game_id=gid, game_date=day, home_team=home, away_team=away,
                home_score=score[0], away_score=score[1], status='completed')


class BoxScoreSkipTest(unittest.TestCase):
    def setUp(self):
        self.today = date.today()
        patcher = patch.dict(os.environ, {'TANK01_API_KEY': 'test'})
        patcher.start()
        self.addCleanup(patcher.stop)
        self.addCleanup(patch.stopall)
        patch.object(boxscores.time, 'sleep').start()
        not_final = Mock(status_code=200)
        not_final.json.return_value = {'body': {'gameStatus': 'Live - In Progress', 'playerStats': {}}}
        self.get = patch.object(boxscores.requests, 'get', return_value=not_final).start()

    def test_older_incomplete_box_is_skipped_but_newest_slate_still_fails(self):
        old = _game('old_SA@BOS', self.today - timedelta(days=2))
        new = _game('new_LAC@SA', self.today - timedelta(days=1), home='SA', away='LAC', score=(101, 99))
        with self.assertRaises(IncompleteBoxScore) as caught:
            run_boxscores(_engine([old, new]))
        self.assertIn('new_LAC@SA', str(caught.exception))
        self.assertEqual(self.get.call_count, 2)

    def test_newest_slate_incomplete_box_fails(self):
        only = _game('only_SA@BOS', self.today - timedelta(days=1))
        with self.assertRaises(IncompleteBoxScore):
            run_boxscores(_engine([only]))

    def test_incomplete_box_is_a_runtime_error_for_existing_callers(self):
        self.assertTrue(issubclass(IncompleteBoxScore, RuntimeError))


if __name__ == '__main__':
    unittest.main()
