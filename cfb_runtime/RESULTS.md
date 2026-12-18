# Game model: market benchmark and rating rebuild

Updated November 13, 2026 with the full 2026 season. Supersedes the September 30
opponent-adjusted efficiency comparison, whose conclusion (do not promote either
efficiency variant) still stands.

## The headline finding

The game model carries **no information the closing line has not already priced.**
Regressing actual margin on both the consensus closing line and the model's own
forecast, over the same 2,398 FBS-versus-FBS games from 2023-2025:

| term | coefficient | std. error | t |
| --- | ---: | ---: | ---: |
| market margin | 0.9906 | 0.0428 | 23.12 |
| model margin | 0.0346 | 0.0492 | 0.70 |

The market coefficient is indistinguishable from one; the model coefficient is
indistinguishable from zero. Blending the model into the line changes
out-of-sample error by +0.001 points, which is nothing.

This was re-tested after the rating rebuild below, which cut model margin error
by more than half a point. The model coefficient **fell** to -0.0221 (t = -0.31).
Making the model more accurate did not make it more informative about the line.

**Therefore: no betting edge is demonstrated, and none should be claimed.** More
features of the same kind - opponent-adjusted season aggregates built from box
scores - are not a promising route to one. A future edge claim has to be measured
as error against the closing line, not as raw MAE, and this file is where that
measurement belongs.

### Re-tested on the full 2026 season (November 13, 2026)

2026 has since grown from 217 completed FBS-versus-FBS games to 570, of which 354
kicked off after the October check and were used for no tuning of any kind. Run 80.
The finding is confirmed and strengthened:

| term | coefficient | std. error | t |
| --- | ---: | ---: | ---: |
| market margin | 1.1513 | 0.1175 | 9.80 |
| model margin | **-0.1558** | 0.1290 | -1.21 |

Totals are worse: the model total coefficient is -0.5878 (t = -2.14), negative at
conventional significance. On the 354 games added since October alone, the model
margin coefficient is -0.1124 (t = -0.63).

Three independent checks agree, and none of them depends on a regression
specification:

1. **Error against the line.** Margin MAE 12.532 versus the market's 11.532;
   total MAE 13.058 versus 12.469. Winner accuracy 72.28% versus 75.79%.
2. **Betting record.** Backing the model's disagreement with the line goes
   266-296-8 against the spread (47.33%) and 264-304-2 on totals (46.48%).
   Break-even at -110 is 52.38%. Larger disagreements do not help: at an edge of
   6 points or more the spread record is 48.80% and the total record *falls* to
   32.56%. The model's strongest totals opinions are its most wrong.
3. **Optimal blend weight is zero.** Sweeping the weight on the model in
   `(1-w)*market + w*model`, error rises monotonically from the first increment
   on both margin and total, with no interior optimum. This sweep is fit *on the
   test data*, the most model-favourable setting available, and it still selects
   w = 0.00. In October the same sweep was a wash at +0.001; with 2.6x the sample
   it is clearly negative.

Zero of 17 slices clear break-even against the spread - by market favourite,
model side, neutral site, week bucket, or line magnitude. The best is 49.82%
(weeks 5-9, n = 281).

**What this means for product.** The model is a sound score predictor and a
dishonest pick generator. Projected scores may ship as game context; nothing
derived from them may ship as a pick, edge or recommendation against a spread or
total. Game spreads and totals are the most efficient markets in American
sports, which is exactly why the POU prop model can carry an edge here and this
cannot - prop markets are thin and these are not.

## Turnover-luck adjustment (November 13, 2026)

Ratings are now fitted on turnover-adjusted scores. This is the only change from
a search of roughly 180 configurations that survived a held-out confirmation.

### Why

Measured on 4,513 games, each net turnover is worth **5.60 points** of margin
(t = 38.0). But a team's turnover margin barely repeats: regressing a game's
turnover margin on that team's prior-games mean gives a persistence coefficient
of **0.088** (t = 4.5). Fumble-recovery luck alone moves margin 4.61 points per
net recovery (t = 10.9).

So roughly 91% of a 5.60-point-per-turnover effect is noise that raw scores
encode as if it were team strength. A team that is plus-two in turnovers looks
about 11 points better than it played.

`_fit_scores` removes `TURNOVER_POINTS` of margin per net turnover from the
scores used to **fit** ratings. The total is preserved and the prediction target
stays the actual margin. Games with no turnover record keep their actual scores,
so a gap in the stats feed degrades a rating rather than dropping a slate.

`TURNOVER_POINTS = 2.0` was selected on 2022-2025 and is well below the 5.11
that full luck-stripping implies, because turnover generation carries some skill
(interceptions track quarterback and defensive quality). The optimum is broad:
every value from 1.0 to 4.0 improves held-out error.

### Measured effect

Selected on 2022-2025, then confirmed once on 2026, which was used for no tuning:

| | 2026 baseline | 2026 adjusted |
| --- | ---: | ---: |
| Margin MAE | 12.532 | **12.455** |
| Winner accuracy | 71.93% | **72.81%** |
| Top-25% confidence hit rate | 90.91% | **91.61%** |
| Top-50% confidence hit rate | 82.81% | **83.86%** |
| Total MAE | 13.058 | 13.057 |

Totals are deliberately unchanged; the adjustment preserves game totals.

Pooled over all five seasons 2022-2026 (n = 3,744) the paired reduction in
absolute margin error is **0.048 points (t = 2.51, p = 0.012)**. On 2026 alone a
10,000-sample bootstrap puts the MAE reduction at 0.091 points, 95% CI
[-0.001, +0.185], P(improvement) = 97.3%.

The confidence-tier gains are **directionally consistent but not individually
significant**: P(improvement) is 66% for the top quartile and 70% for the top
half. The accuracy gain is established; the claim that the most confident picks
specifically got better is supported but not proven.

### It still does not produce a betting edge

Against the spread the adjustment moves 2026 from 47.33% to 48.75%, and totals
from 46.48% to 46.13%. Break-even is 52.38%. The encompassing model coefficient
stays negative (-0.141, t = -1.08). A better model is still not an informative
one about the line.

## Tested and rejected, November 2026

Recorded so none of it is retried. All measured on 2022-2025 and, where
promising, checked against 2026.

- **Recency half-life 240 -> 120 days.** The clearest dev result of the whole
  search: a smooth U-shaped marginal curve with an interior optimum, improving
  all four dev seasons, dev MAE 12.813 -> 12.683. On the held-out 2026 it made
  error **worse** (12.532 -> 12.663). A smooth curve on development data is not
  evidence of generalisation. Half-life stays at 240.
- **`total_alpha` 20 -> 5.** Improved dev total error, worsened 2026 total error
  (13.058 -> 13.134). Rejected.
- **Blowout capping of the rating target.** Twelve cap/slope combinations, all
  worse than no cap. Garbage-time scoring is apparently not the problem.
- **Per-team home-field advantage.** Badly worse (dev MAE 12.682 -> 13.376).
  About 135 extra parameters against ~800 games per season.
- **Fading the model's large disagreements.** At an edge of 10+ points, backing
  the model loses at 44.7%, so fading wins at 55.3% - but p = 0.21 and the
  per-season split is 61.8%, 51.1%, 58.9%, 45.7%. Noise, not a strategy.
- **A meta-model over the ATS outcome.** Logistic on edge size, line magnitude,
  week and home-favourite status. No coefficient reached |t| = 1.6.
- **Market thinness.** Only 9 of 3,174 dev games were priced by a single book,
  and hit rate across 2-, 3- and 4-book games shows no pattern (all p > 0.7).
  Book-to-book disagreement is equally flat.
- **Betting the opening line instead of the close.** Directionally correct - the
  open is softer, 49.81% versus 49.02% - but nowhere near break-even. The model
  does weakly anticipate the open-to-close move (coefficient +0.015, t = 2.01),
  which is statistically real and economically nil: a 10-point disagreement
  predicts 0.15 points of movement. Mean closing-line value is +0.05 points
  (t = 1.3).
- **Hyperparameters as a route to edge.** Across 84 margin configurations the
  entire achievable ATS range was 48.1% to 50.6%, and the best-ATS settings had
  the *worst* error. Nothing in the weighting reaches the market.

The pattern is consistent and has a cause: the model's inputs are final scores,
which the market also sees in full. It is a strict subset of market information,
so no reweighting of it can beat the line. The turnover adjustment works because
it corrects how those scores are *interpreted*, not because it adds information.

## Moneyline, measured for the first time (December 3, 2026)

The spread and total were already shown to lose. The moneyline had never been
tested, and winner accuracy of 72.8% invited the assumption that it might pay.
It does not: the price is what accuracy is sold at.

Backing the side whose de-vigged market probability the model's win probability
exceeds, flat one-unit stakes at the median available price, 3,777 games across
2022-2026:

| selection | n | win rate | ROI | t |
| --- | ---: | ---: | ---: | ---: |
| every game | 3777 | 36.01% | **-7.90%** | -2.94 |
| edge >= 2% | 3151 | 34.18% | -7.06% | -2.35 |
| edge >= 5% | 2327 | 33.18% | -5.55% | -1.59 |
| edge >= 10% | 1296 | 32.33% | -2.95% | -0.63 |
| edge >= 15% | 594 | 29.80% | -9.04% | -1.36 |

Held out 2026 alone is worse: -15.39% ROI over 745 games (t = -3.00). The low
win rates are expected rather than alarming, because the model's probability
departs from the price most often on underdogs; the ROI is the number that
matters and no bucket is positive.

The market also forecasts the winner better on its own terms - Brier 0.1847
against the model's 0.1961, accuracy 71.70% against 69.82% - and the model's
probability adds nothing to the market's in an encompassing regression
(coefficient +0.060, t = +0.78).

So all three markets this model could be bet into lose money, which is why
`game_forecasts` pins every pick column to 'pass' with a CHECK constraint
rather than leaving the choice to calling code.

### A measurement error worth recording

The first run of this test reported **+64.95% ROI at t = +3.73** for the subset
where the model's side was the favourite, and an encompassing coefficient of
t = +3.82. Both were artefacts of aggregating American odds with
`percentile_cont(0.5)`.

American odds are discontinuous: no price exists between -100 and +100.
Interpolating across that gap is meaningless, and a game with one book at -110
and another at +110 produced a median of exactly 0, which converts to an
infinite payout and poisoned the sums. Consensus prices must be converted to
decimal payouts or implied probabilities first, aggregated there, and converted
back. `cfb/forecast.py` does this and a test asserts no output can land inside
the impossible band.

The lesson generalises past odds: a result that contradicts everything else
measured about a model is a reason to audit the measurement before believing
it, and the implausibly large effect here was the tell.

### Roughly 1% of book rows have their sides swapped

Separately, live data contains rows whose spread sign contradicts their own
moneyline. One December 2026 game carried spread +14 with the home side at +460
on one book and -14 with the home side at -650 on another - opposite claims
about who is favoured. The median of the two is a 0.00 spread with both
moneylines positive, which no book could offer.

Incoherent rows are now dropped before aggregation, and a game whose surviving
books still disagree on the favourite is published with `sanity_flag` of
'suspect' and no market context at all.

This mattered enough to re-check the headline finding, since corrupted market
numbers would corrupt every record measured against them. It did not create it:

| treatment | spread record | 2026 only |
| --- | ---: | ---: |
| all book rows, as originally measured | 49.55% | 49.93% |
| incoherent rows dropped | 49.59% | 49.80% |
| sign-conflict games also excluded | 49.41% | 49.93% |

The record moves by less than 0.2 points under any treatment and stays about
three points below the 52.38% break-even. 1.85% of games were affected.

## New data sources investigated, November 13, 2026

Weather, injuries and recent player form were tested as additions. None of them
improved the model, and the reason is consistent: each is already in the line.

### The decisive test

For a feature to produce edge it has to predict the outcome **after controlling
for the closing line**. Regressing actual margin on the closing line plus each
candidate, over 3,174 dev games:

| term | t |
| --- | ---: |
| closing line | +22.39 |
| QB changed last game | +0.95 |
| rest differential | +0.65 |
| conference game | +0.06 |
| pregame Elo difference | -0.15 |
| wind speed (on totals) | -0.77 |
| temperature (on totals) | +1.09 |
| precipitation (on totals) | +0.08 |

The market coefficient is 1.0087. Nothing else reaches significance.

Several of these features **do** predict margin on their own - a team whose
primary passer changed in its last game plays 1.26 points worse (t = -2.04),
conference games run 1.54 points tighter (t = -2.13), pregame Elo is strongly
significant (t = +3.52). All of it is already priced. Measuring a feature against
the outcome and measuring it against the line are different questions, and only
the second one is about edge.

### Weather

`/games/weather` is reachable and was ingested for 2022-2026 (15,812 rows:
temperature, wind, precipitation, snowfall, humidity, indoor flag).

Two independent findings kill it:

1. **The market prices wind.** Under hit rates by wind bucket are 49.19%
   (0-5 mph), 48.67% (5-10), 51.97% (10-15), 51.32% (15+), and actual-minus-line
   is *positive* in every bucket. There is no monotone pattern to exploit.
2. **It cannot be served anyway.** The endpoint returns observed weather for
   completed games only - week 13 of 2026 came back empty. Shipping any weather
   feature would require a separate forecast provider keyed to venue
   coordinates, so a backtest using observed weather would overstate what is
   knowable before kickoff.

Extreme conditions are untestable rather than ruled out: across four seasons
there were 58 games above 20 mph, 17 above 25 mph, 7 below 20 F and **one** with
snow. College football ends before deep winter, so this tail will not gain power.

### Injuries

CFBD exposes no injury endpoint, and college football has no mandatory injury
report. The closest available proxy was built from `player_offense`: whether a
team's primary passer in its most recent game differs from its season-to-date
modal passer, plus the rolling concentration of passing attempts. It fires on
about 15% of games and, as above, is already priced.

This is the structural reason to stop here. The market learns lineup news from
beat reporters hours before kickoff; we would be inferring it from last week's
box score. On the one dimension where an edge plausibly exists we are
permanently behind, and no amount of modelling fixes an information deficit.

### Also rejected this round

- **First-three-quarter ratings.** Fitting on Q1-Q3 scores to excise garbage time
  made error monotonically worse: -0.004, -0.036, -0.087, -0.149 as the blend
  moved from quarter to full. With the blowout cap above, two independent
  attempts at garbage-time removal have now failed. Late-game scoring apparently
  carries more signal than noise.
- **Separate offence and defence ratings.** Giving the second stage the four
  components instead of the collapsed margin gained +0.0097 dev MAE and made
  totals worse. The fitted coefficients are near-symmetric (+1.12, -0.80, -0.90,
  +0.96), so the collapse discards very little. Below the threshold where a dev
  gain survives - the half-life change was five times larger and still failed.
- **Rest, travel and conference flags.** Nothing individually or jointly.

### Success rate, and a collection gap worth fixing

Success rate and explosiveness from `advanced_game_stats`, entered as
prior-games means, gained **+0.0171** dev MAE - real, but a third of the turnover
adjustment, and it **cannot ship**: `advanced_game_stats` holds zero 2026 rows.

`advanced-stats` exists as a CLI command but is wired into no pipeline stage and
no cron. The table was last written on 2026-09-30 by a manual backfill covering
through 2025. Scheduling it is a prerequisite to ever using these features, and
is worth doing regardless so the season is not lost.

`/venues` is also reachable (852 rows with latitude, longitude, elevation, dome,
timezone) if travel distance, altitude or body-clock features are wanted later.

## Rating rebuild

Two changes, both validated on held-out 2026 data that was used for no tuning:

1. **Separate regularization for margin and total.** Margin is a difference of
   four team coefficients, so shrinkage pulls every matchup toward a coin flip.
   Total is a sum, which benefits from much heavier shrinkage. One shared alpha
   was a compromise that suited neither. Margin now fits at alpha 0.2, total at
   alpha 20. Both are interior optima, not grid edges.
2. **Recency decays on days, not seasons.** The previous `0.45 ** (year - season)`
   step weighted a week-1 game exactly like a week-13 game. Replaced with a
   240-day half-life. Lookback widened from 2 seasons to 3.

Pooled over 2,398 games, 2023-2025 (chronological development folds):

| Model | Margin MAE | Total MAE | Winner accuracy |
| --- | ---: | ---: | ---: |
| Previous `score-ridge-v0` | 13.345 | 12.967 | 69.64% |
| Current `score-ridge-v1` | 12.804 | 12.919 | 70.73% |
| Consensus closing line | 12.000 | 12.685 | 72.49% |

Paired bootstrap over 4,000 resamples: margin -0.541, 95% CI [-0.682, -0.393];
total -0.048, 95% CI [-0.082, -0.011]. Margin improves in all three seasons
independently (-0.519, -0.558, -0.546).

### Held-out 2026

The 2026 season was used for no tuning of any kind. Measured first at week 5
(217 games) and again at week 12 (570 games):

| Model | Margin MAE | Total MAE | Winner accuracy |
| --- | ---: | ---: | ---: |
| Previous `score-ridge-v0`, 217 games | 14.370 | 12.184 | 73.73% |
| Current `score-ridge-v1`, 217 games | 12.566 | 12.167 | 80.18% |
| Current `score-ridge-v1`, 570 games | 12.532 | 13.058 | 72.28% |
| Consensus closing line, 570 games | 11.532 | 12.469 | 75.79% |

Margin error is essentially unchanged on 2.6x the sample (12.566 to 12.532),
which is the result that matters: the dual-alpha and decay constants were chosen
when 2026 held 217 games and did not overfit them. Mean margin bias is +0.051
points.

The October caveat that 217 games was too small to read winner accuracy from was
correct. That figure regressed from 80.18% to 72.28% and the 80% should be
treated as small-sample noise, not as something the model lost. Total error is
the one figure that genuinely worsened (12.167 to 13.058); the model projects
totals 1.09 points low on average, the same downward bias on right-skewed
outcomes seen in the POU projections.

## Tested and rejected

Each of these was implemented, measured on identical evaluation games, and
reverted. They are recorded so they are not retried without new evidence.

| Change | Result | Decision |
| --- | --- | --- |
| Rest days / bye-week differential | margin 13.303 to 13.303; both together 13.322 | Rejected, no effect |
| Replacing the two-stage map with the raw rating | margin 13.833 vs 13.303 | Rejected, the second stage is worth 0.530 |
| Day half-life 120d | margin +0.122, inconsistent across seasons | Rejected |
| Day half-life 180d | margin -0.048 but sign-flips in 2025 | Rejected for 240d, which is consistent |
| Closing line as a model feature | margin 12.017, identical to the line alone | Not adopted; see below |

The line as a feature produces a better predictor but the fitted coefficient on
the ratings is zero, so it is the line wearing a model's clothes. It is recorded
in `market_benchmark` on every backtest run rather than smuggled into the
feature set.

## Betting lines

`cfb_model_v1.betting_lines` holds 15,411 provider quotes for 2021-2026, ingested
through `python -m cfb.cli lines --years ...`. Coverage on the evaluation set is
100% of games, median 3 books per game. `backtest.run` now records a
`market_benchmark` block on every run so the comparison can never quietly lapse.

## Reproduce

```sh
python -m cfb.cli migrate
python -m cfb.cli lines --years 2021 2022 2023 2024 2025 2026
python -m cfb.cli backtest --test-year 2025
python -m unittest discover -s tests
```
