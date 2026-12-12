# Athena query results

Database `gold`. Glue tables: budget_tier_summary, cast_size_summary, movie_performance.

Views created: v_q1_budget_tiers, v_q1_budget_correlation, v_q1_top_awarded_films, v_q2_cast_size_buckets, v_q2_cast_size_correlation.

## Q1: Average MovieLens rating and Wikidata awards for each TMDB budget tier
Saved query `q1_budget_tiers`

```sql
SELECT budget_tier, movies, movies_with_10plus_ratings, avg_movielens_rating,
       avg_awards_per_movie, pct_movies_with_award, total_oscar_wins, avg_budget_usd
FROM budget_tier_summary
ORDER BY budget_tier
```

| budget_tier | movies | movies_with_10plus_ratings | avg_movielens_rating | avg_awards_per_movie | pct_movies_with_award | total_oscar_wins | avg_budget_usd |
|---|---|---|---|---|---|---|---|
| 1: under $5M | 1632 | 310 | 3.776 | 0.81 | 32.4 | 384 | 1847781 |
| 2: $5M-$20M | 2031 | 574 | 3.515 | 0.74 | 22.1 | 408 | 10960561 |
| 3: $20M-$50M | 1617 | 616 | 3.304 | 0.47 | 18.1 | 208 | 30338496 |
| 4: $50M-$100M | 768 | 400 | 3.250 | 0.48 | 18.6 | 94 | 67013830 |
| 5: $100M+ | 390 | 255 | 3.357 | 1.12 | 31.8 | 107 | 148973590 |

## Q1: Correlation of budget with rating and with award count (films in all 3 sources, 10+ ratings)
Saved query `q1_budget_correlation`

```sql
SELECT COUNT(*) AS movies,
       ROUND(CORR(CAST(budget_usd AS DOUBLE), CAST(avg_rating AS DOUBLE)), 3) AS corr_budget_vs_rating,
       ROUND(CORR(CAST(budget_usd AS DOUBLE), CAST(award_count AS DOUBLE)), 3) AS corr_budget_vs_awards
FROM movie_performance
WHERE matched_tmdb AND matched_wikidata AND budget_usd IS NOT NULL AND num_ratings >= 10
```

| movies | corr_budget_vs_rating | corr_budget_vs_awards |
|---|---|---|
| 2155 | -0.167 | -0.002 |

## Q1: Most-awarded films with their budget and MovieLens rating
Saved query `q1_top_awarded_films`

```sql
SELECT title, release_year, budget_tier, budget_usd, avg_rating, num_ratings, award_count, oscar_wins
FROM movie_performance
WHERE matched_tmdb AND matched_wikidata AND budget_usd IS NOT NULL
ORDER BY oscar_wins DESC, award_count DESC, num_ratings DESC
LIMIT 10
```

| title | release_year | budget_tier | budget_usd | avg_rating | num_ratings | award_count | oscar_wins |
|---|---|---|---|---|---|---|---|
| Titanic | 1997 | 5: $100M+ | 200000000 | 3.414 | 140 | 29 | 11 |
| Lord of the Rings: The Return of the King, The | 2003 | 4: $50M-$100M | 94000000 | 4.119 | 185 | 15 | 11 |
| Ben-Hur | 1959 | 2: $5M-$20M | 15000000 | 3.941 | 34 | 13 | 11 |
| West Side Story | 1961 | 2: $5M-$20M | 6000000 | 3.603 | 34 | 11 | 10 |
| English Patient, The | 1996 | 3: $20M-$50M | 27000000 | 3.711 | 45 | 15 | 9 |
| Last Emperor, The | 1987 | 3: $20M-$50M | 23800000 | 3.692 | 26 | 13 | 9 |
| Amadeus | 1984 | 2: $5M-$20M | 18000000 | 4.184 | 76 | 14 | 8 |
| Cabaret | 1972 | 1: under $5M | 4600000 | 3.000 | 5 | 12 | 8 |
| My Fair Lady | 1964 | 2: $5M-$20M | 17000000 | 4.043 | 35 | 11 | 8 |
| Gandhi | 1982 | 3: $20M-$50M | 22000000 | 3.833 | 27 | 10 | 8 |

## Q2: TMDB revenue and MovieLens audience for each Wikidata cast-size bucket
Saved query `q2_cast_size_buckets`

```sql
SELECT cast_size_bucket, movies, avg_cast_size, movies_with_revenue, avg_revenue_usd,
       median_revenue_usd, avg_num_movielens_ratings, avg_movielens_rating
FROM cast_size_summary
ORDER BY cast_size_bucket
```

| cast_size_bucket | movies | avg_cast_size | movies_with_revenue | avg_revenue_usd | median_revenue_usd | avg_num_movielens_ratings | avg_movielens_rating |
|---|---|---|---|---|---|---|---|
| 1: 1-5 | 1089 | 3.2 | 497 | 19472811 | 2155000 | 2.7 | 3.572 |
| 2: 6-10 | 2019 | 8.2 | 1379 | 30170579 | 10443316 | 5.1 | 3.401 |
| 3: 11-20 | 3710 | 15.0 | 3057 | 64989824 | 25067959 | 11.1 | 3.389 |
| 4: 21+ | 1929 | 30.2 | 1683 | 140065378 | 57719093 | 20.4 | 3.445 |

## Q2: Correlation of cast size with revenue and with number of MovieLens ratings
Saved query `q2_cast_size_correlation`

```sql
SELECT COUNT(*) AS movies,
       ROUND(CORR(CAST(cast_size AS DOUBLE), CAST(revenue_usd AS DOUBLE)), 3) AS corr_cast_vs_revenue,
       ROUND(CORR(CAST(cast_size AS DOUBLE), CAST(num_ratings AS DOUBLE)), 3) AS corr_cast_vs_num_ratings
FROM movie_performance
WHERE matched_tmdb AND matched_wikidata AND cast_size IS NOT NULL AND revenue_usd IS NOT NULL
```

| movies | corr_cast_vs_revenue | corr_cast_vs_num_ratings |
|---|---|---|
| 6616 | 0.341 | 0.26 |
