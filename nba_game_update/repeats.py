"""Recognise a finished game that Tank01 repeats under a later date's ID.

On Dec 3, 2026 getNBAScoresOnly listed 20261203_IND@ATL and 20261203_TOR@SA: the Dec 2 games,
same teams and same final scores. Stored as new games they double-count in ratings, and their
box scores later come back incomplete, which stopped the whole results job from Dec 5.

A game is a repeat only when a different game ID, completed 1-2 days earlier, has the same home
team, away team and final score. The earliest copy is the real game and is always kept.
"""
from datetime import date, datetime

WINDOW_DAYS = 2


def _day(value) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = str(value)
    return datetime.strptime(text[:10], "%Y-%m-%d").date() if "-" in text else datetime.strptime(text[:8], "%Y%m%d").date()


def _final(game):
    if game.get("home_score") is None or game.get("away_score") is None:
        return None
    if game.get("status", "completed") != "completed":
        return None
    return (game["home_team"], game["away_team"], int(game["home_score"]), int(game["away_score"]))


def repeat_of(game, others, window_days=WINDOW_DAYS):
    """The earlier game ID this game repeats, or None."""
    final = _final(game)
    if final is None:
        return None
    day = _day(game["game_date"])
    for other in others:
        if other["game_id"] == game["game_id"] or _final(other) != final:
            continue
        if 0 < (day - _day(other["game_date"])).days <= window_days:
            return other["game_id"]
    return None


def repeated_ids(games, window_days=WINDOW_DAYS):
    """IDs of every game in `games` that repeats an earlier one in `games`."""
    return {g["game_id"] for g in games if repeat_of(g, games, window_days)}
