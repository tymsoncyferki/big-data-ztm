# AI log – Emil
 
The prompts are quoted exactly as I wrote them; they are follow-up questions and ideas I had after the first versions of the files were created. The responses are summaries of the AI's answers, with the numbers from our runs; every number was checked against the notebook outputs. 
---
 
### 1. Why a split in the EDA?
**Prompt:**
> so what's the point in creating split in eda?
 
**Response:**
The EDA split and the split in `train_model.py` have different jobs.
 
- **EDA split (offline model selection).** In the notebooks, all models must be compared on the same days, and the test period must be used only once at the end. So the split is fixed once, after looking at the data: train 18.11–1.12 (14 days, 16.2M rows, 59 %), validation 2–5.12 (4 days, 4.8M rows, 17 %), test 6–11.12 (6 days, 6.7M rows, 24 %). The EDA showed what has to be taken into account: the start-up days 15–17.11 are left out, December is harder than November (mean delay 3.66 / 3.72 min in validation / test vs 2.70 min in training), and the test period has only 12 % weekend rows, so weekends are reported as a separate scenario.
- **Split in `train_model.py` (nightly retraining).** The script runs every night on the newest data, so a fixed date range would quickly become outdated. It uses a rolling split: if each of the last 30 complete days has data, 28 days are used for training and 2 for validation, otherwise the last 20 % of the time. The newest day is left out because it may be incomplete. There is a 15-minute gap ("purge") between training and validation, because the target looks 10–15 minutes ahead: without it, a training row from 10:55 would have its target inside the validation period.
- Both splits are **by time, never random**, because a model must be tested on days it has not seen.
 
### 2. How the repeatable sampling works
**Prompt:**
> which in the code is cheap ordering and which is proper hash
 
**Response:**
In `stable_cap` there are two steps, and they use two different hashes.
 
1. **Cheap filter (no sorting).** Every row gets `_cap_hash = xxhash64(_sort_time, trip_id, side_number, lat, lon)`. `pmod(_cap_hash, 1 000 000)` turns it into a number from 0 to 999 999, spread evenly. The filter keeps rows below `keep_below = 1.1 × max_rows / total × 1 000 000`, so it keeps about 10 % more rows than needed. This is just a filter on each row, so Spark does not have to sort millions of rows.
2. **Exact cut (sorting a small rest).** The remaining rows (about `1.1 × max_rows`) are sorted by `_cap_hash` and then by `_cap_tie`, and `limit(max_rows)` keeps exactly `max_rows` of them. `_cap_tie` is an `xxhash64` of all columns. It is only a tie-break for the rare rows that have the same key hash, so the order is always fully defined.
 
The hash does not follow time, trip or position, so the kept rows behave like a random sample. Unlike `sample()`, the result does not depend on how the data is split into partitions: **the same input always gives the same rows.** This makes runs reproducible and keeps the quality-gate comparisons fair. If there are fewer rows than `max_rows`, all rows are used.
 
### 3. Hyperparameter grid without `CrossValidator`
**Prompt:**
> but shouldn't we have param grid?
 
**Response:**
Yes, but not with Spark's `CrossValidator` or `TrainValidationSplit`, because they split the rows randomly. In our data, neighbouring minutes of the same vehicle are almost the same row, and the targets overlap in time. With random folds, the model would be validated on rows that are almost copies of its training rows, and the result would look better than it really is. So the grid is a simple loop, and every setting is scored on the same fixed validation period (a sample of 500,000 rows from 2–5.12).
 
The grid has **5 numbers of trees (15, 25, 50, 75, 100) × 2 depths (4, 6) = 10 settings**, but it needs only **2 trainings**. A GBT builds its trees one after another and never changes the earlier ones, so the first 50 trees of a 100-tree model *are* the 50-tree model. `evaluateEachIteration` gives the validation error after every tree in one pass, so one 100-tree model per depth gives all five numbers of trees. Training took about 60 s (depth 4) and 87 s (depth 6). I checked this shortcut by training a model with that number of trees directly: it gave the same MAE as the curve.
 
### 4. More trees
**Prompt:**
> is it guaranteed that more trees would be always better? 200 trees?
 
**Response:**
No. Every new tree corrects part of the remaining error on the **training** data, so the training error keeps falling. On new data, the gains get smaller and smaller, and at some point the trees start to learn noise that is specific to the training days (overfitting). The step size 0.1 (each tree corrects only 10 % of the error) and the large number of rows make this slow, but it is not guaranteed that more is always better.
 
Our validation MAE (in minutes) shows the diminishing returns:
 
| trees | 15 | 25 | 50 | 75 | 100 |
|---|---|---|---|---|---|
| depth 4 | 1.867 | 1.842 | 1.812 | 1.799 | 1.793 |
| depth 6 | 1.832 | 1.817 | 1.796 | 1.785 | 1.779 |
 
From 75 to 100 trees, depth 6 gains only about 0.4 s. 200 trees would probably give a very small extra gain at twice the training time, which matters for the nightly retraining on our small cluster. So the grid stops at 100 trees.
 
### 5. Jumps in the validation curve
**Prompt:**
> Okay but what's with this sudden drastic change
 
**Response:**
For a while we tried early stopping instead of the grid. Spark's built-in early stopping stopped after only 11 trees: it stops at the first tree that does not improve the validation error by `validationTol`, with no patience, so one noisy step is enough. Then we trained more trees and looked at the whole validation curve. It had sudden jumps (around 60 trees) instead of a smooth line.
 
To check whether this was a technical artifact, we first looked at checkpointing. `checkpointInterval` only matters when a checkpoint directory is set, and none was set, so that wasn't the cause. Then I trained a 100-tree model **directly**: its MAE was 1.964, exactly the value on the curve. So the jumps were real behaviour of the model, not a bug. A likely reason is that with only 11 training days and a few validation days, a single tree can learn a pattern of the training days that affects many validation rows. Early stopping was dropped, and we went back to the grid with 14 training days, where the curves are smooth (question 4).
 
### 6. Columns vs model contract
**Prompt:**
> wait so how many columns does a dataset from train_model.py have / and does it differ from model contract
 
**Response:**
`ml_dataset` has **44 columns**. The model contract (`spark/ml/model_contract.py`, `FEATURE_VERSION = 2`) has **35 features**:
 
- **33 columns are used directly:** `route_type`, `direction_id`, `lat`, `lon`, `hour_local`, `day_of_week`, `is_weekend`, `is_rush_hour`, `speed_kmh`, `speed_avg_5min_kmh`, `last_delay_s`, `last_delay_age_s`, `delay_change_s`, `last_stop_sequence`, `trip_last_sequence`, `trip_progress`, 10 weather columns (`temp_air`, `temp_road`, `humidity`, `wind_speed`, `wind_dir_sin`, `wind_dir_cos`, `precip_intensity`, `is_raining`, `weather_station_dist_m`, `weather_missing`) and 7 air-quality columns (`air_pm10`, `air_pm2_5`, `air_no2`, their three `*_dist_m` distances, `air_missing`).
- **2 are made by `prepare_features`:** `route_code` (a number from 0 to 1023 made from a hash of `route_short_name`) and `last_delay_known` (0 when there is no delay history yet).
- **11 columns are not features:** the row key (`date`, `event_time_utc`, `trip_id`, `side_number`, `service_date`), `route_id`, `route_short_name` (replaced by `route_code`), `wind_dir` (replaced by its sine and cosine) and the target columns (`target_delay_s`, `target_horizon_s`, `has_target`).
 
`prepare_features` also replaces missing values with default values. The same function is used for training and in the stream, so the model always gets the features in the same form.
 
### 7. Same features as before our changes?
**Prompt:**
> was it the same in the script before?
 
**Response:**
Yes. In the original script, the pipeline was `VectorAssembler(inputCols=list(VECTOR_COLUMNS))` and a `GBTRegressor` with `GBT_PARAMS` (15 trees, depth 4, step 0.1). The new `build_pipeline(params=None, features=None)` uses exactly these defaults when it's called without arguments, which is what the nightly run does. The arguments exist only so that the notebook can build the same pipeline with other settings (for the grid) or fewer features (for the ablation).
 
The changes to the script are elsewhere:
- the first incomplete days are skipped (start date 18.11);
- the repeatable hash sampling;
- the evaluation (both baselines, bias, scenarios, feature importances) saved in `metadata.json`;
- an optional rule that the quality gate must also beat "no change" (off by default).
 
The mock run on the cluster passed twice with identical results.
 
### 8. Reusing production code in the notebook
**Prompt:**
> why doesn't it come from train_model.py?
 
**Response:**
It should, so the notebook was changed to import it. Now `model_ml.ipynb` takes `build_pipeline`, `GBT_PARAMS`, `add_baselines`, `error_metrics` and `feature_importances` from `train_model.py`, and `prepare_features` from `model_contract.py`. Every GBT in the notebook (production settings, grid, ablation, final model) is built by `build_pipeline`. Only the linear regression is written in the notebook, because production has no linear model.
 
This has two advantages:
- The results describe exactly the models that can run in the speed layer, with the same features and the same metric definitions as the nightly training.
- If someone changes `train_model.py` later, the notebook automatically uses the new code instead of an old copy.
 
### 9. Ablation for both models
**Prompt:**
> what about doing this on 15 trees 4 depth AND 100 trees 6 depth? side by side plots
 
**Response:**
Both models were trained again without some features and scored on the same validation sample:
 
| model | all 35 features | without `is_raining` | without the 17 weather and air features |
|---|---|---|---|
| production GBT (15 trees, depth 4) | MAE 1.867 / RMSE 3.795 | no change | +0.1 s MAE, +0.4 s RMSE |
| chosen GBT (100 trees, depth 6) | MAE 1.779 / RMSE 3.669 | no change | MAE 1.754 / RMSE 3.631 (−1.5 s / −2.3 s) |
 
- Removing `is_raining` changes nothing, so the model doesn't seem to use the flag. `precip_intensity` stays, so the model can learn its own threshold. Also, in this data the flag was still `precip_intensity > 0`, because the data was exported before the per-station thresholds were added.
- Removing all weather and air-quality features makes practically no difference for the small model and a small improvement for the larger one. A possible explanation is that the larger model learns weather patterns of the November training days that don't repeat in December.
- The differences are about 1 % of the MAE and come from one validation sample of four days, so they may partly be noise. The careful conclusion is that the weather features **do not improve the model on this data**, not that weather has no effect on delays.
- The final model keeps all 35 features, because the speed layer expects the full feature contract.
 
### 10. Plan for the next milestone
**Prompt:**
> maybe for the next milestone what is needed is just to collect more data?
 
**Response:**
More data is the most important step, but not the only one.
 
- **Why more data:** we have only 24 usable days (about one month), the weather varied little, and December was clearly harder than November. Both the weather ablation and the drift between the periods need more days and different conditions to give reliable answers.
- **A concrete weakness to work on:** on the test days, the model is better than "no change" in 10 of 11 scenarios. The exception is vehicles more than 10 minutes late, where its MAE is 5.56 min vs 3.44 for "no change", with a bias of −1.83 min. This group is 6 % of the rows but adds roughly 8 s to the overall MAE. One option is to combine the model with "no change" for these vehicles, another is to add features that describe large delays better.
- **Other steps:** check the weather features again on a new export built with the per-station precipitation thresholds; consider 100 trees / depth 6 for production after measuring the training time on the cluster; and consider requiring the quality gate to beat "no change" as well.
 