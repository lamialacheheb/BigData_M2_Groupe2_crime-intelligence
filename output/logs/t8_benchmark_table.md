| Expérience | Configuration | Run 1 (s) | Run 2 (s) | Run 3 (s) | Moyenne (s) | Écart-type (s) | Tâches | Shuffle écrit (Mo) |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| 1. cores | local[1], CSV | 2.220 | 2.028 | 2.215 | 2.154 | 0.110 | 4 | 0.05 |
| 1. cores | local[*], CSV | 0.867 | 0.647 | 0.823 | 0.779 | 0.117 | 5 | 0.06 |
| 2. format | CSV (291 Mo, texte) | 0.996 | 0.976 | 0.831 | 0.934 | 0.090 | 5 | 0.06 |
| 2. format | Parquet (mêmes données brutes) | 0.214 | 0.158 | 0.150 | 0.174 | 0.035 | 5 | 0.06 |
| 3. cache | sans cache (3 requêtes) | 4.371 | 4.323 | 4.517 | 4.404 | 0.101 | 15 | 0.04 |
| 3. cache | avec cache (3 requêtes) | 0.415 | 0.312 | 0.273 | 0.333 | 0.073 | 15 | 0.04 |
| 4a. shuffle partitions | 200 partitions (AQE off) | 0.587 | 0.533 | 0.557 | 0.559 | 0.027 | 205 | 0.16 |
| 4a. shuffle partitions | 16 partitions (AQE off) | 0.178 | 0.154 | 0.157 | 0.163 | 0.013 | 21 | 0.08 |
| 4b. partitionnement | Parquet simple, filtre 2025 | 0.131 | 0.118 | 0.110 | 0.120 | 0.010 | 6 | 0.07 |
| 4b. partitionnement | Parquet partitionné par année | 0.143 | 0.101 | 0.094 | 0.113 | 0.027 | 5 | 0.06 |
| 5. jointure | Sort-Merge Join (broadcast désactivé) | 0.809 | 0.743 | 0.705 | 0.752 | 0.052 | 9 | 2.90 |
| 5. jointure | Broadcast Join | 0.249 | 0.275 | 0.234 | 0.253 | 0.020 | 7 | 0.00 |
