-- Forward game forecasts, served to the app by fetch_cfb_game_predictions.
--
-- This is deliberately separate from game_predictions, which holds backtest
-- rows keyed by run_id and always carries actual scores. A forecast is written
-- before kickoff and has no actuals, so mixing the two would make "is this a
-- result or a projection" a question about which columns are null.
--
-- Columns mirror nfl_model_v2.game_predictions so the backend endpoint is the
-- same shape as fetch_nfl_game_predictions and the client needs no new
-- handling. One difference is substantive rather than structural: the three
-- market pick columns are always 'pass' and is_bettable is always false.
--
-- That is not a placeholder. Measured on 570 held-out 2026 games, backing this
-- model against the closing number loses money on every market it could be
-- bet into: 48.75% against the spread, 46.1% on totals, and -7.9% ROI on the
-- moneyline (-15.4% in 2026 alone), against a 52.38% break-even at -110. The
-- model's own inputs are final scores, which the market already prices in
-- full. What it does produce honestly is a projected score and a calibrated
-- win probability, so those are populated and the picks are not. See RESULTS.md.
CREATE TABLE IF NOT EXISTS cfb_model_v1.game_forecasts (
 game_id bigint NOT NULL,
 model_version text NOT NULL,
 made_at timestamptz NOT NULL DEFAULT now(),
 season integer NOT NULL,
 week integer,
 -- projections: what the model honestly produces
 predicted_home_margin double precision,
 predicted_total double precision,
 p_home_win double precision,
 predicted_winner_id bigint,
 -- market context at forecast time
 vegas_spread double precision,
 vegas_total double precision,
 vegas_home_moneyline integer,
 vegas_away_moneyline integer,
 vegas_books integer,
 -- pick columns, kept for payload parity with the other leagues and always
 -- 'pass'. A CHECK makes shipping a live pick a schema change, not an accident.
 ml_pick text NOT NULL DEFAULT 'pass' CHECK (ml_pick = 'pass'),
 spread_pick text NOT NULL DEFAULT 'pass' CHECK (spread_pick = 'pass'),
 total_pick text NOT NULL DEFAULT 'pass' CHECK (total_pick = 'pass'),
 is_bettable boolean NOT NULL DEFAULT false CHECK (is_bettable = false),
 sanity_flag text,
 explanation text,
 explanation_generated_at timestamptz,
 top_factors json,
 created_at timestamptz NOT NULL DEFAULT now(),
 PRIMARY KEY (game_id, model_version)
);

-- The endpoint reads the upcoming slate ordered by kickoff, and re-forecasts
-- upsert onto the same key, so this index serves the only hot query.
CREATE INDEX IF NOT EXISTS game_forecasts_made_at
  ON cfb_model_v1.game_forecasts(made_at DESC);
