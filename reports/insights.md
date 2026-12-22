# Wine Quality Insights

After cleaning the data and removing duplicates, I ended up with **5,320** unique rows: **1,359** red wines and **3,961** white wines.

| Type | Count | Avg Alcohol | Avg Fixed Acidity | Avg Volatile Acidity | Avg Residual Sugar | Avg Quality |
|---|---:|---:|---:|---:|---:|---:|
| red | 1,359 | 10.43 | 8.31 | 0.53 | 2.52 | 5.62 |
| white | 3,961 | 10.59 | 6.84 | 0.28 | 5.91 | 5.85 |

### Average Alcohol by Quality

| Quality | Avg Alcohol |
|---:|---:|
| 3 | 10.22 |
| 4 | 10.22 |
| 5 | 9.87 |
| 6 | 10.65 |
| 7 | 11.51 |
| 8 | 11.91 |
| 9 | 12.18 |

## What I noticed

1. **Better ratings usually have more alcohol.** From score 5 (`9.87%`) up to score 9 (`12.18%`), average alcohol goes up steadily. Scores 3 and 4 sit slightly higher at `10.22%`, so it's not a perfectly straight line (and those extreme scores usually have far fewer wines).
2. **There is way more white wine than red.** White wine is about three-quarters of the cleaned dataset (`3,961` vs `1,359`). If you average everything together without splitting by wine type, the white wine numbers pull the whole result toward them.
3. **White wine scores a bit higher on average.** It has `5.85` average quality and `10.59%` alcohol, compared to `5.62` and `10.43%` for red.
4. **Red wine is more acidic.** It has higher fixed acidity (`8.31` vs `6.84`) and almost double the volatile acidity (`0.53` vs `0.28`).
5. **White wine is sweeter.** Average residual sugar is `5.91` for white wine, more than twice as high as red (`2.52`).

Just to be clear: seeing two numbers move together does **not** mean one causes the other. More alcohol is linked to higher ratings here, not proof that adding alcohol makes a wine better.

## pandas vs PySpark

| pandas | PySpark |
|---|---|
| `pd.read_csv()` | `spark.read.csv()` |
| `df[cols]` | `select()` |
| `df[condition]` | `filter()` |
| `groupby()` | `groupBy()` |
| `mean()` | `agg(avg(...))` |
| `to_csv()` | `write.parquet()` |

**What changes when the data doesn't fit in one computer's RAM?**
pandas works right away on a single machine and tries to hold the whole table in memory, so if the file gets too big, it slows down or crashes. PySpark splits the data into chunks (partitions) across multiple cores or machines, plans all steps first (lazy evaluation), and only runs them when you ask for a final result. Saving the clean output as Parquet also makes future reads much faster because it stores data by column, keeps the schema, and compresses the files.