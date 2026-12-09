# African Lion Habitat and Movement Analysis

CS 535 — Large-Scale Data Analysis 

Lindsey Nielsen & Juliet Bremang

Fall 2026

## Overview

This project uses PySpark to explore how African lions select habitat in relation to human settlements, vegetation, water, terrain, season, and sex.

[View Presentation](https://docs.google.com/presentation/d/e/2PACX-1vS_vYQ8zViHQ1X4IGOiQM--iS0vHz3cXNnELKyamgcAdb5wToEUvk8xXhE3deZCu3A0M5egn35x8_Hn/pub?start=false&loop=false&delayms=30000)

## Dataset

- **Source:** [Coexistence from a lion’s perspective](https://zenodo.org/records/10719203)
- **File:** `Lion_collar_data_processed.csv`
- **Size:** Approximately 1.1 GB
- **Study area:** Ngorongoro Conservation Area, Tanzania
- **Animals:** 22 GPS-collared African lions
- **Format:** CSV with 17 documented fields and an additional exported row index

Each row describes the endpoint of an observed movement or a simulated alternative. For each observed movement, researchers generated 50 alternative endpoints based on the lion’s movement patterns. These represent places the lion could plausibly have reached from the same starting point.

The `case_` column marks observed endpoints (`TRUE`) and simulated alternatives (`FALSE`). The `step_id_` column groups each observed endpoint with its alternatives. Comparing these locations helps account for the habitat available near the lion during each movement.

## Research Questions
Juliet
1. Do lions choose locations closer to human settlements at night, and does this change between wet and dry seasons?
2. When lions move near settlements, do they choose locations with more forest or shrub cover?
3. Do lions choose locations closer to water sources during the dry season?

Lindsey

4. Do male and female lions differ in their use of rugged terrain?
5. Do lions favor different land-cover types during long-distance dispersal?
6. How does the density of nearby settlements relate to habitat selection when distance to the nearest settlement is similar?

## Main Variables

| Columns | Meaning |
| --- | --- |
| `id`, `step_id_`, `case_` | Lion identifier, movement comparison group, and observed versus simulated endpoint |
| `Dry_season`, `Night` | Wet/dry season and day/night indicators |
| `Male`, `Dispersal_movement` | Sex and whether a movement belongs to long-distance dispersal |
| `Land_cover`, `ForShrub` | Land-cover category and percentage of forest/shrub cover within 50 meters |
| `Dist_human` | Distance to the nearest boma or building, in meters |
| `Dens_human_1k`, `Dens_human_3k`, `Dens_human_5k` | Measures of nearby boma/building density within 1, 3, and 5 kilometers |
| `Dist_river`, `Dist_water` | Distances to the nearest river and water source, in meters |
| `TRI` | Terrain ruggedness index |
| `EVI` | Satellite-derived vegetation greenness, summarized by season |

A **boma** is a livestock enclosure. Land-cover codes are `1` for open land, `2` for forest, and `3` for shrubland. Binary indicators use `1` for dry season, nighttime, male, and dispersal, respectively.

## Requirements

- Access to the CS cluster and HDFS
- Python with PySpark, Jupyter/IPython kernel support, and Matplotlib
- VS Code with Remote SSH, Python, and Jupyter extensions when using VS Code

## Dataset Setup

HDFS home directories are private, so each user must upload the dataset to their own HDFS `data` folder.

1. Download `Lion_collar_data_processed.csv` from the [dataset page](https://zenodo.org/records/10719203) and place it in the project’s local `data` folder on the cluster.

2. From the project root, run:

   ```bash
   hdfs dfs -mkdir -p "/user/$USER/data"
   hdfs dfs -put data/Lion_collar_data_processed.csv "/user/$USER/data/"
   ```

3. In the notebook, replace `your_username` with the username you use to log in to the cluster:

   ```python
   username = "your_username"
   data_path = f"hdfs:///user/{username}/data/Lion_collar_data_processed.csv"
   ```

After the upload, the notebook reads from your HDFS copy. To keep the local CSV out of Git, add this entry to the root `.gitignore`:

```gitignore
/data/Lion_collar_data_processed.csv
```

## Running the Notebook

1. Connect to the CS cluster and open the project folder.
2. Open `african_lion_analysis.ipynb`.
3. Select the cluster’s Python kernel with PySpark available.
4. Run the notebook cells in order, starting with imports and Spark session creation.
5. Stop the Spark session when finished with `spark.stop()`.

## Analysis Approach

Data preparation will check inferred types, missing values, category codes, and movement groups. Observed endpoints will be compared with alternatives from the same `step_id_`. For example, the observed distance to a building can be compared with the median distance among that step’s alternatives.

Spark will perform filtering, grouping, joins, and aggregation. Small aggregated results will be collected for plotting. Where appropriate, results will also be summarized per lion so individuals with more recorded movements do not dominate comparisons.

The processed CSV provides day/night and seasonal indicators. Exact timestamps and geographic coordinates are absent from its schema. The study follows 22 lions, and repeated movements from the same lion are related observations. Conclusions should describe patterns within this study population.

## Spark Tuning and Optimization

| Optimization | Where we used it | Effect |
| --- | --- | --- |
| Early filtering and column selection | In Question 4, we kept only observed endpoints and selected the lion ID, sex, and terrain ruggedness. In Question 6, we kept the five columns needed for distance matching and settlement density. | Fewer rows and columns entered later grouping operations. This reduced the amount of data Spark needed to move between workers after reading the CSV. |
| Broadcast join | In Question 5, we used `F.broadcast(cover_types)` for the three-row lookup containing open land, forest, and shrubland. | Each worker could compare its local movement records with all three cover types without redistributing the larger movement table for this join. Each endpoint still generated three comparisons, including cover types absent from that step. |
| Matching through aggregation | In Question 6, we grouped endpoints by lion, movement step, and 100-meter distance band. Within each group, we calculated the observed density and the average density of the simulated alternatives. | Spark produced one summary per matched step without joining the endpoint table to itself or creating a separate observed–alternative pair for every comparison. |
| Aggregation in stages | In Question 4, Spark calculated one mean per lion before grouping by sex. In Question 6, it reduced 130,312 matched steps to 22 per-lion summaries before calculating the final averages. | The final aggregation operated on a much smaller table. This also gave each lion equal weight regardless of how many movements its collar recorded. |
| RDD persistence | In Questions 1–3, we used `.persist(StorageLevel.MEMORY_AND_DISK)` to cache grouped movement steps. | Spark reused the prepared movement data across model iterations rather than repeating the grouping and transformation operations. Data that could not fit in memory could be stored on disk. |
| Partition control | In Questions 1–3, we used `.groupByKey(64)` to distribute movement groups across 64 partitions. | Explicitly controlled how grouped movement data was distributed across Spark tasks, allowing multiple movement groups to be processed in parallel. |
| Tree-based aggregation | In Questions 1–3, we used `.treeReduce()` to combine log-likelihood values, gradients, and information matrices across movement steps. | Combined intermediate results in stages rather than collecting every individual result on the driver, reducing the driver's aggregation workload. |
| Distributed aggregation before collection | In Questions 1–3, we used `.reduceByKey(np.add)` to combine model scores by lion before calling `.collect()`. | Only aggregated scores for each lion were transferred to the driver instead of individual scores for every movement step. This reduced network transfers and driver memory usage. |

## Small-Dataset Testing
The test dataset is included in the repository at [`data/lion_collar_small.csv`](data/lion_collar_small.csv).

### How the sample was created

We used PySpark to select eight movement steps from the full dataset by `step_id_`. For each selected step, we kept the observed endpoint and every simulated alternative recorded for that step. This produced **402 rows from five lions**: eight observed endpoints and 394 alternatives.

The sample includes male and female lions, wet and dry seasons, and daytime and nighttime movements. It also includes Laipangwa both during and outside dispersal, so the land-cover query can compare the same lion under both conditions.

### How to run the tests

From the project root on the cluster, upload the [small test dataset](data/lion_collar_small.csv) to your HDFS `data` folder once:

```bash
hdfs dfs -mkdir -p "/user/$USER/data"
hdfs dfs -put data/lion_collar_small.csv "/user/$USER/data/"
```

In the notebook’s dataset-loading cell, set:

```python
use_full_dataset = False
```

Rerun the loading cell and all six queries to reproduce the small-dataset results. To reproduce the full-dataset findings, set `use_full_dataset = True` and rerun the same cells.

The purpose of the small dataset is to verify that all six analyses execute correctly and that their reported calculations are consistent. Questions 1–3 use conditional logistic regression, while Questions 4–6 use grouped comparisons and aggregations. Because the test dataset contains only eight movement steps from five lions, the regression estimates and confidence intervals may be unstable. Ecological conclusions are therefore based on the full dataset rather than the test sample.

### Q1. Do lions choose locations closer to human settlements at night, and does this change between wet and dry seasons?

The eight movement steps include two wet-season daytime movements, one wet-season nighttime movement, four dry-season daytime movements, and one dry-season nighttime movement. We used conditional logistic regression to compare observed endpoints with their available alternatives.

| Condition | Distance effect (per km) | 95% Confidence interval |
| --- | ---: | ---: |
| Wet, day | -1.4654 | [-4.2772, 1.3463] |
| Wet, night | -986.3535 | [-1092.6190, -880.0881] |
| Dry, day | -7.2448 | [-12.9359, -1.5538] |
| Dry, night | -70.0919 | [-75.4873, -64.6964] |

A negative coefficient indicates selection for locations closer to human settlements. We checked the calculated distance effects by combining the corresponding model coefficients. For example:

- Wet, night: -1.4654 - 984.8881 = -986.3535
- Dry, day: -1.4654 - 5.7794 = -7.2448
- Dry, night: -1.4654 - 984.8881 - 5.7794 + 922.0411 = -70.0918

These calculations match Spark's reported effects, allowing for rounding. However, the extremely large nighttime coefficients indicate potential model instability due to the limited number of nighttime movements. These results are useful for checking the implementation but should not be used to draw conclusions about lion behavior.

### Q2. When lions move near settlements, do they choose locations with more forest or shrub cover?

We used conditional logistic regression to examine how selection for forest and shrub cover changes with distance from human settlements. The model measures the effect of a 10-percentage-point increase in forest and shrub cover.

| Distance from settlement | Cover effect | 95% Confidence interval |
| --- | ---: | ---: |
| 0.5 km | 1.4577 | [0.8854, 2.0300] |
| 1 km | 2.1635 | [1.0837, 3.2432] |
| 2 km | 3.5749 | [1.4713, 5.6786] |
| 5 km | 7.8093 | [2.6261, 12.9925] |

We checked the cover effect at each distance using the estimated cover coefficient (0.7520) and the interaction coefficient between distance and cover (1.4115).

- 0.5 km: 0.7520 + (0.5 × 1.4115) ≈ 1.4577
- 1 km: 0.7520 + (1 × 1.4115) = 2.1635
- 2 km: 0.7520 + (2 × 1.4115) ≈ 3.5749
- 5 km: 0.7520 + (5 × 1.4115) ≈ 7.8093

These calculations match Spark's reported effects within rounding precision. In this test sample, selection for forest and shrub cover increased with distance from settlements. However, the small sample limits the reliability of this pattern.

### Q3. Do lions choose locations closer to water sources during the dry season?

The sample contains three wet-season movements and five dry-season movements. We used conditional logistic regression to compare selection based on distance to water between the two seasons.

| Condition | Distance effect (per km) | 95% Confidence interval |
| --- | ---: | ---: |
| Wet season | 0.4775 | [-0.3479, 1.3028] |
| Dry season | -0.9647 | [-2.4159, 0.4865] |
| Dry minus wet | -1.4422 | [-3.4586, 0.5742] |

We checked the difference between seasons by subtracting the wet-season effect from the dry-season effect:

-0.9647 - 0.4775 = -1.4422

This matches Spark's reported difference. The negative dry-season coefficient indicates selection for locations closer to water in the test sample. However, all three confidence intervals include zero, so the sample does not provide sufficient evidence of a difference between seasons.

### Q4. Do male and female lions differ in their use of rugged terrain?

The sample contains eight observed locations from five lions. We checked the result by calculating the average terrain ruggedness index (TRI) for each sex from the individual lion means.

| Sex | Lions | Observed locations | Calculation from individual means | Spark result |
| --- | ---: | ---: | --- | ---: |
| Female | 2 | 2 | (34.6426 + 28.2721) / 2 = 31.46 | 31.46 |
| Male | 3 | 6 | (72.5778 + 79.9906 + 0) / 3 = 50.86 | 50.86 |

Both results match the hand calculations. Laipangwa contributed four of the six male locations, but his mean TRI appears only once in the male calculation. This confirms that the final comparison gives each lion equal weight.

### Q5. Do lions favor different land-cover types during long-distance dispersal?

Laipangwa was the only lion in the sample with observations both during and outside dispersal, so the expected comparison group was one lion. Spark returned one lion for all three land-cover types. Each gap below is the percentage of observed endpoints in that cover type minus its average percentage among the available alternatives.

| Land-cover type | Outside dispersal (pp) | During dispersal (pp) | Change (pp) |
| --- | ---: | ---: | ---: |
| Forest | −9.00 | +1.02 | +10.02 |
| Open land | −1.00 | −1.02 | −0.02 |
| Shrubland | +10.00 | 0.00 | −10.00 |

We checked the change column by subtracting the outside-dispersal gap from the during-dispersal gap. For example, forest changed by 1.02 − (−9.00) = +10.02 percentage points. As a second check, the gaps sum to zero within each condition, as expected because open land, forest, and shrubland together account for all endpoints.

### Q6. Does nearby settlement density differ when distance to the nearest settlement is similar?

Of the eight movement steps in the test dataset, six had at least one simulated alternative in the same 100-meter distance band as the observed endpoint. These six steps represented four lions. Giving each lion equal weight, the average settlement density within 1 km was **11.7500** at observed endpoints and **7.6068** at matched alternatives.

The expected difference from these averages is **11.7500 − 7.6068 = +4.1432**, which matches Spark’s reported average density gap. In this test sample, lions used locations with higher nearby settlement density on average. One of the four lions showed the opposite pattern.

## Full-Dataset Findings

### Q1. Do lions choose locations closer to human settlements at night, and does this change between wet and dry seasons?
Each used location was compared with its alternatives, by time of day and season
Dry-season days: lions chose locations farther from settlements (odds ratio 1.13 per km)
Remarks: no clear approach to settlements at night in either season

### Q2. When lions move near settlements, do they choose locations with more forest or shrub cover?
Lions chose more forest or shrub cover at every distance tested (odds ratio 1.10–1.13)
The preference was slightly stronger closer to settlements
Remarks: cover is favored everywhere, a bit more near settlements

### Q3. Do lions choose locations closer to water sources during the dry season?
Wet season: lions chose locations closer to water (odds ratio 0.90 per km)
Dry season: similar estimate (0.91) but uncertain
Remark: no clear evidence of stronger selection for water in the dry season

### Q4. Do male and female lions differ in their use of rugged terrain?

We measured terrain ruggedness at the locations where lions actually ended their movements. A higher terrain ruggedness index (TRI) means the ground is more uneven. Because some collars recorded many more locations than others, we calculated each lion’s average TRI first, then averaged those values by sex. This gave each lion equal weight.

The 8 female lions had an average TRI of **71.77**, compared with **63.13** for the 14 male lions, a difference of **8.64 units**. Individual lions varied considerably. For example, average TRI among females ranged from 7.84 to 145.69. In this sample, females used more rugged locations on average, although the group average tells us little about how rugged the terrain was for any particular lion.

### Q5. Do lions favor different land-cover types during long-distance dispersal?

Dispersal is a long-distance movement in which a lion travels beyond its usual home range. We compared the same seven lions during and outside dispersal. For each movement, we compared the land cover at the actual endpoint with the cover at simulated endpoints the lion could have reached. The table shows how far use was above (+) or below (−) availability, in percentage points.

| Land-cover type | Outside dispersal | During dispersal |
| --- | ---: | ---: |
| Open land | −10.53 | −3.84 |
| Forest | +2.92 | +0.18 |
| Shrubland | +7.60 | +3.66 |

**Shrubland remained the most favored cover type, but the preference weakened during dispersal.** Open land showed the largest shift. Lions still used it less often than expected, but the gap narrowed from 10.53 to 3.84 percentage points. Forest use came closest to its availability during dispersal. Across all three cover types, the lions’ endpoints more closely reflected the habitats available to them while traveling beyond their home ranges.

### Q6. How does the density of nearby settlements relate to habitat selection when distance to the nearest settlement is similar?

Two locations can be equally close to the nearest building or livestock enclosure while differing in how many others are nearby. To examine that distinction, we compared each observed endpoint with alternatives from the same movement step and the same 100-meter distance band. We then compared settlement density within 1 km of those endpoints, giving each lion equal weight.

Across **130,312 matched movement steps from 22 lions**, average settlement density was **0.5124 at used locations** and **0.5209 at available alternatives**. For **15 of the 22 lions**, the locations they used had lower settlement density on average than their matched alternatives. This suggests a slight tendency to use areas with sparser settlements when distance to the nearest settlement was similar, although the average gap was small (−0.0085).

## Attribution

Jansson, I., Parsons, A., Singh, N., Faust, L., Kissui, B., Mjingo, E., Sandström, C., and Spong, G. *Coexistence from a lion’s perspective: Movements and habitat selection by African lions (Panthera leo) across a multi-use landscape.*

**Dataset DOI:** https://doi.org/10.5061/dryad.j6q573nnb

Variable definitions and details of simulated alternatives are documented in the [dataset README](https://zenodo.org/records/10719203/preview/README.md?include_deleted=0).
