# Crime Intelligence — Analyse spatio-temporelle des incidents — Groupe 2
## Projet Big Data avec PySpark | Master 2 Informatique | UAMOB 2026–2027

**Scénario.** Notre équipe d'analyse de données travaille pour un observatoire urbain. Elle étudie les incidents enregistrés par la police de Chicago pour comprendre leur répartition dans le temps et dans l'espace.

**Question centrale.** Comment les catégories d'incidents enregistrés évoluent-elles selon les lieux, les périodes et les circonstances ?

**Groupe à un seul membre.** LACHEHEB Lamia a réalisé l'ensemble du projet. Les rôles A à E de la répartition proposée lui reviennent tous.

| Membre | Nom | Tâches |
|---|---|---|
| A à E | LACHEHEB Lamia | 1 à 9 (chargement, qualité, filtrage, agrégations, jointures, Spark SQL, visualisations, fonctions Window, performances, analyse spécialisée) |

---

## Démarrage rapide (reproduire les résultats)

Environnement : **Java 17**, **Python 3.11**, **PySpark 3.5.x**, pandas < 3, matplotlib, pyarrow, Jupyter.

```powershell
# 1. Environnement (Windows PowerShell ; sous Linux/macOS : source .venv/bin/activate)
python -m venv .venv
.venv\Scripts\activate
python -m pip install --upgrade pip
pip install -r requirements.txt

# 2. Données (environ 300 Mo, vers data/raw/, jamais dans Git)
python src/download_data.py

# 3. Notebook, exécuté de haut en bas
jupyter lab notebooks/Crime_Intelligence_Group2.ipynb
```

> **Windows :** pour écrire du Parquet, Spark a besoin de `winutils.exe` et `hadoop.dll` (Hadoop 3.3) dans `C:\hadoop\bin`, de la variable `HADOOP_HOME=C:\hadoop` et de `C:\hadoop\bin` dans le `PATH`. Sans eux, l'écriture de la Task 1 échoue. Autre solution : exécuter le projet dans WSL. Adapter aussi `spark.driver.memory` (4g par défaut) à la RAM de la machine.

`src/crime_pipeline.py` reproduit la Task 1 (nettoyage et écriture Parquet) sous forme de script autonome (`python src/crime_pipeline.py`). `src/spark_ui_screenshots.py` produit les captures Spark UI de la Task 8 (`python src/spark_ui_screenshots.py`, après le notebook).

---

## 1. Résumé exécutif

Nous avons analysé **1 212 567 incidents** enregistrés à Chicago de 2021 à 2025. Le fichier est techniquement propre (aucun doublon, aucune date invalide). En revanche, 6,5 % des heures sont des heures par défaut (00:00 ou 12:00) et 1,7 % des incidents n'ont pas de coordonnées : ces valeurs ont été isolées avant toute analyse horaire ou spatiale.

Le volume progresse de 10,5 % entre 2021–2022 et 2024–2025. Cette hausse est portée par les vols et une vague de vols de véhicules (pic en 2023), puis le volume recule de 8 % en 2025. Les infractions liées aux armes (−39 %) et les *robberies* (−27 %) baissent fortement.

La ville se partage entre un centre et un nord dominés par les **vols** (jusqu'à 41 % des incidents) et un sud et un ouest dominés par les **violences physiques**. Le centre-ville est la zone qui a le plus progressé (+28 % pour le district Central).

Le rythme horaire est commun à toute la ville (creux à 5 h, pic à 15 h). Enfin, le classement des quartiers change complètement selon que l'on regarde les volumes ou les taux pour 1 000 habitants (corrélation de rang de 0,46).

## 2. Description des données

| Élément | Valeur |
|---|---|
| Source / URL | City of Chicago Data Portal — [Crimes - 2001 to Present](https://data.cityofchicago.org/Public-Safety/Crimes-2001-to-Present/ijzp-q8t2) (`ijzp-q8t2`), export API CSV |
| Référentiels | [IUCR Codes](https://data.cityofchicago.org/resource/c7ck-438e) (434 codes), [Community Areas](https://data.cityofchicago.org/resource/igwz-8jzy) (77 aires), [ACS 5 Year Data by Community Area](https://data.cityofchicago.org/resource/t68z-cikk) (population ACS 2023), [Police Stations](https://data.cityofchicago.org/resource/z8bn-74gv) (22 districts) |
| Date de téléchargement | 20 décembre 2026 (`output/logs/download_log.json`) |
| Période couverte | 1er janvier 2021 – 31 décembre 2025 (5 années complètes) |
| Dictionnaire de données | Métadonnées officielles conservées avec l'extraction : `output/logs/data_dictionary.md` (21 colonnes, types et descriptions) |
| Fichiers utilisés | `crimes_2021_2025.csv`, `iucr_codes.csv`, `community_areas.csv`, `acs_community_area.csv`, `police_stations.csv` |
| Format source | CSV (API Socrata) ; converti en Parquet (`data/processed/`) |
| Taille totale sur disque | 291 Mo (CSV) ; 60 Mo en Parquet nettoyé |
| Nombre de lignes avant nettoyage | 1 212 567 |
| Nombre de lignes après nettoyage | 1 212 567 (aucune suppression nécessaire ; valeurs invalides neutralisées) |
| Principales colonnes | `id`, `case_number`, `date`, `iucr`, `primary_type`, `description`, `location_description`, `arrest`, `domestic`, `beat`, `district`, `ward`, `community_area`, `latitude`, `longitude` (+ 15 colonnes dérivées : `year_month`, `hour`, `dow`, `period`, `default_time`…) |

Répartition par année : 210 051 (2021), 240 548 (2022), 263 909 (2023), 259 719 (2024), 238 340 (2025).

## 3. Task 1 — Qualité des données

| Contrôle | Résultat |
|---|---|
| Lignes avant nettoyage | 1 212 567 |
| Lignes après nettoyage | 1 212 567 |
| Doublons détectés | 0 sur `id` ; 67 lignes en doublon de contenu (dossier, date, code, adresse), toutes des homicides à plusieurs victimes, conservées |
| Valeurs nulles principales | coordonnées 20 536 (1,69 %), `location_description` 6 471 (0,53 %), `community_area` 113, `ward` 25 |
| Valeurs incohérentes détectées | 2 coordonnées hors de Chicago (X = Y = 0) ; 1 721 aires invalides (0 ou nulle) ; 1 669 districts invalides (1 588 « 061 » = adresse inconnue, 81 « 031 ») ; 16 districts écrits « 16 » au lieu de « 016 » ; 49 063 heures à 00:00:00 et 30 067 à 12:00:00 (heures par défaut) ; 49 045 incidents le 1er du mois (contre environ 40 000 pour les autres jours) |
| Règles de nettoyage appliquées | R1 doublons d'`id` supprimés ; R2 dates illisibles ou hors période supprimées ; R3 à R5 coordonnées, aires et districts invalides mis à `null` (incident conservé) ; normalisation du district sur 3 caractères ; R6 heures et dates par défaut **signalées** (`default_time`, `first_of_month`) et exclues des analyses horaires et journalières ; R7 colonnes temporelles dérivées |

**Choix et informations perdues.** Aucune ligne n'a été supprimée : chaque anomalie ne concerne qu'un champ. Neutraliser ce champ garde l'incident utilisable pour toutes les autres analyses. Restent perdus : la localisation de 20 538 incidents, volontairement masquée par la ville pour les faits sensibles (11,6 % des agressions sexuelles), et l'heure réelle de 79 130 incidents, surtout des fraudes et des vols découverts après coup.

## 4. Task 2 — Filtrage et exploration

| Filtre (question métier) | Résultat |
|---|---|
| F1 — incidents de nuit (22 h–6 h) en 2025, hors heures par défaut | 56 770 ; *battery* 22,3 %, *theft* 16,0 %, *criminal damage* 15,9 % |
| F2 — homicides + infractions armes, été 2024 | 2 605 ; en tête : district 003 (21 homicides, 221 infractions armes), 007, 011 |
| F3 — violences domestiques à domicile le week-end | 56 677 ; 14,8 % d'arrestations |
| F4 — incidents CTA aux heures de pointe en semaine | 4 965 ; *battery* 1 560, *theft* 1 013, *assault* 599 |
| F5 — vols de véhicules par trimestre, 2021 / 2023 / 2025 | 1er trimestre : 2 218 → 7 316 → 3 779 |

**Cas extrêmes** (top 20 district × jour, et jours atypiques selon la règle de Tukey Q3 + 1,5 IQR, soit 345 jours-district, 0,89 %) :

| District | Date | Incidents | Explication |
|---|---|---:|---|
| 001 Central | 29/07/2022 | 192 | Festival Lollapalooza (Grant Park) |
| 001 Central | 30/07/2022 | 181 | Lollapalooza |
| 001 Central | 31/07/2021 | 137 | Lollapalooza |
| 019 Town Hall | 25/06/2023 | 124 | Pride Parade |
| 019 Town Hall | 26/06/2022 | 106 | Pride Parade |

Ces pics sont des faits réels liés à de grands rassemblements, pas des erreurs. Les jours atypiques les plus fréquents tombent autour du 4 juillet. Avant l'exclusion des 1ers du mois, c'étaient les 1ers janvier : un effet des dates par défaut.

## 5. Task 3 — Agrégations

| Catégorie | Incidents | Part (%) | Taux d'arrestation (%) | Part domestique (%) | Par jour | Évolution 2021→2025 |
|---|---:|---:|---:|---:|---:|---:|
| Theft | 269 063 | 22,19 | 5,79 | 5,12 | 147,4 | +35,3 % |
| Battery | 214 698 | 17,71 | 16,26 | 54,38 | 117,6 | +5,4 % |
| Criminal damage | 137 255 | 11,32 | 3,62 | 14,71 | 75,2 | +4,6 % |
| Assault | 108 902 | 8,98 | 10,47 | 29,23 | 59,6 | +6,2 % |
| Motor vehicle theft | 100 319 | 8,27 | 2,96 | 1,65 | 54,9 | +62,8 % |
| Deceptive practice | 85 005 | 7,01 | 2,73 | 1,68 | 46,6 | −14,5 % |
| Robbery | 42 890 | 3,54 | 7,24 | 2,50 | 23,5 | −26,6 % |
| Weapons violation | 39 655 | 3,27 | 63,10 | 0,72 | 21,7 | −39,4 % |
| Narcotics | 29 038 | 2,39 | 97,39 | 0,23 | 15,9 | +36,7 % |

**Dénominateurs.** Part = incidents de la catégorie / incidents du groupe (district ou ville) sur la même période. Taux d'arrestation = incidents avec arrestation / incidents du groupe. Moyenne journalière = incidents / 1 826 jours calendaires. Seuil minimal de 500 incidents pour les classements par taux (25 catégories retenues sur 31).

**Interprétation.** Le taux d'arrestation reflète surtout la manière dont l'infraction est découverte. Les infractions constatées par la police (stupéfiants 97 %, port d'arme sans permis 97 %) s'opposent à celles signalées après coup par la victime (fraudes 2,7 %, vols de véhicules 3,0 %). Entre districts, la part de violences va de 23 % (019) à 46 % (007 Englewood) et la part domestique de 7 % (018) à 29 % (015 Austin). Le district 011 Harrison a le taux d'arrestation le plus élevé (27 %), lié à ses 14,6 % de stupéfiants.

**Parts par année et par mois** (dénominateur = total de l'année ou du mois, toutes catégories). Les vols de véhicules passent de 5,1 % des incidents en 2021 à 11,1 % en 2023, puis 7,2 % en 2025. Selon le mois calendaire, la part des vols monte de 20,8 % en janvier à 23,4 % en juillet. Celle des *battery* culmine en mai (19,0 %) et celle des vols de véhicules en octobre (9,5 %).

## 6. Task 4 — Jointures

| Jointure | Type | Lignes en entrée | Lignes en sortie | Non appariées |
|---|---|---:|---:|---:|
| crimes ⋈ codes IUCR (`iucr`) | inner (+ left_anti) | 1 212 567 | 1 212 567 | 0 |
| crimes ⟕ districts (`district`) | left (broadcast) | 1 212 567 | 1 212 567 | 1 669 |
| aires ⟕ population ACS (nom normalisé) | left (+ left_anti dans les deux sens) | 77 | 77 | 0 |
| crimes ⟕ aires + population (`community_area`) | left (broadcast) | 1 212 567 | 1 212 567 | 1 721 |
| crimes ⋉ aires ≥ 60 000 hab. | left_semi | 1 212 567 | 345 016 | — |

**Clés et contrôles.** Les 4 référentiels ont une clé unique (vérifiée) : relations plusieurs-à-un, sans multiplication de lignes possible (lignes comptées avant et après chaque jointure). L'ACS ne contient que le nom de l'aire : la jointure se fait sur un nom normalisé (lettres majuscules) et le `left_anti` confirme que les 77 aires sont appariées (2 647 621 habitants). Les incidents non appariés sont exactement les codes neutralisés en Task 1. La population est une estimation unique (ACS 2023), appliquée aux 5 années. Les petites tables sont diffusées (Broadcast Join), comme le montre le plan `BroadcastHashJoin … BuildRight`.

## 7. Task 5 — Spark SQL

Vues temporaires : `crimes`, `iucr_codes`, `area_pop`, `districts`.

1. **Catégorie dominante par district** (CTE + `GROUP BY` + `HAVING COUNT(*) >= 500` + `ROW_NUMBER`). *Theft* est n°1 dans 13 districts et *battery* dans 9. Les plus concentrés : 018 Near North (39,1 % de vols), 019 Town Hall (37,2 %), 001 Central (35,4 %).
2. **Changement entre périodes comparables** P1 (2021–2022) et P2 (2024–2025) (sous-requête + `HAVING`). Ville : +10,5 % (450 599 → 498 059). Plus fortes hausses : 001 Central +28,2 %, 012 Near West +22,9 %, 019 Town Hall +21,2 %. Seule baisse : 011 Harrison −3,5 %.
3. **Taux d'arrestation comparé à la moyenne de la ville** (13,3 %) (CTE + jointure IUCR + `HAVING COUNT(*) >= 1000` + sous-requête scalaire). Stupéfiants +84 points, homicides +28 points (41 %), fraudes −10,6 points.
4. **Volumes contre taux pour 1 000 habitants** (CTE + `RANK`). Fuller Park passe du 72ᵉ rang en volume au 1er en taux.

**SQL ↔ DataFrame.** La requête 2 a été réécrite avec l'API DataFrame : `exceptAll` dans les deux sens donne 0 ligne de différence, les résultats sont identiques. Le plan physique est le même (optimiseur Catalyst).

## 8. Task 6 — Visualisations

![Tendance mensuelle](output/figures/t6_01_monthly_trend.png)
![Évolution annuelle indexée](output/figures/t6_03_yearly_index_by_category.png)
![Heure × jour](output/figures/t6_04_hour_weekday_heatmap.png)

Autres figures : `t6_02_monthly_by_category.png`, `t6_05_hourly_profile_by_category.png`, `t6_06_district_volume_mix.png`.

**Interprétation.** Les incidents remontent du creux COVID (471 par jour en février 2021) jusqu'à 783 par jour en août 2023, puis reculent en 2025. Chaque année, le niveau est plus haut de l'été à l'automne qu'en hiver, de 20 à 45 % selon l'année. Les vols de véhicules ont connu une vague exceptionnelle : indice 276 en 2023 (base 100 = 2021), retombé à 163 en 2025. Armes et *robberies* sont en baisse continue depuis 2023. Le creux quotidien est à 5 h (10,5 incidents par heure le mardi) et le pic vers 15 h en semaine (38,2 le vendredi). Le week-end décale l'activité vers la nuit. Les vols de véhicules et les *robberies* culminent en soirée (22 h et 21 h), les stupéfiants à 11 h, ce qui suit les horaires de patrouille. Les heures par défaut (00:00 et 12:00 pile) sont exclues de ces graphiques horaires.

## 9. Task 7 — Window Functions

| Analyse | Fonction(s) utilisée(s) | Résultat principal |
|---|---|---|
| Classement par groupe | `dense_rank`, `row_number`, `sum` cumulé avec `rowsBetween(unboundedPreceding, 0)`, partition = district | Le top 3 des catégories pèse de 46 % (011 Harrison) à 63 % (018 Near North) des incidents du district. |
| Variation entre périodes | `lag`, `lead`, partition = district (ou district × catégorie), ordre = année | Plus fortes hausses en 2022 : 001 Central +42 % (vols +64 %) ; vols de véhicules +175 % (003) et +162 % (002). Stupéfiants −40 % dans le 011. |
| Cumul ou moyenne mobile | `avg` sur `rowsBetween(-2, 0)`, `sum` cumulé par année, `rank` mensuel | Cumul annuel fin juin : +16,4 % (2023), +0,6 % (2024), −8,6 % (2025). En moyenne mobile, 001 Central passe du 19ᵉ au 5ᵉ rang des districts entre mars 2021 et décembre 2025. |

Une fenêtre garde chaque ligne et lui ajoute une valeur calculée sur ses voisines (partition = le groupe, ordre = la séquence, cadre = les lignes prises en compte). Un `groupBy`, lui, réduit chaque groupe à une seule ligne. Les fenêtres sont appliquées à des tables déjà agrégées, pour éviter de trier le million de lignes.

## 10. Task 8 — Performance

**Opération mesurée :** `groupBy("district", "primary_type").count()` suivi de l'action `collect()`, sur 1 212 567 lignes. On l'a aussi déclinée en 3 requêtes successives (cache), en filtre sur 2025 (partitionnement) et en jointure avec la table IUCR. **Machine :** Linux, 4 cœurs logiques, 15,7 Go de RAM, Java 21 (OpenJDK), Python 3.11.18, Spark 3.5.10, `spark.driver.memory = 4g`, `spark.sql.shuffle.partitions = 16`, AQE activée sauf pour l'expérience 4a. Une exécution d'échauffement, puis 3 exécutions mesurées par configuration. Le résultat est vérifié identique dans chaque expérience.

| Configuration | Run 1 (s) | Run 2 (s) | Run 3 (s) | Moyenne (s) |
|---|---:|---:|---:|---:|
| local[1], CSV brut | 2.220 | 2.028 | 2.215 | 2.154 |
| local[*], CSV brut | 0.867 | 0.647 | 0.823 | 0.779 |
| local[*], CSV (291 Mo) | 0.996 | 0.976 | 0.831 | 0.934 |
| local[*], Parquet (mêmes données brutes, 55 Mo) | 0.214 | 0.158 | 0.150 | 0.174 |
| Sans cache (3 requêtes sur sous-ensemble issu du CSV) | 4.371 | 4.323 | 4.517 | 4.404 |
| Avec cache (mise en cache préalable : 2,76 s) | 0.415 | 0.312 | 0.273 | 0.333 |
| Partitionnement A : 200 partitions de shuffle (205 tâches) | 0.587 | 0.533 | 0.557 | 0.559 |
| Partitionnement B : 16 partitions de shuffle (21 tâches) | 0.178 | 0.154 | 0.157 | 0.163 |
| Parquet simple, filtre 2025 | 0.131 | 0.118 | 0.110 | 0.120 |
| Parquet partitionné par année, filtre 2025 | 0.143 | 0.101 | 0.094 | 0.113 |
| Sort-Merge Join (9 stages, 2,9 Mo de shuffle) | 0.809 | 0.743 | 0.705 | 0.752 |
| Broadcast Join (4 stages, 0 Mo de shuffle) | 0.249 | 0.275 | 0.234 | 0.253 |

![Benchmark](output/figures/t8_benchmark.png)

Plans d'exécution (`explain("formatted")`) : `output/logs/t8_plan_*.txt`. Mesures complètes (écart-type, stages, tâches, shuffle) : `output/logs/t8_benchmark_results.csv`. La conversion CSV vers Parquet a pris 2,9 s (coût payé une seule fois).

**Spark UI.** Les captures sont dans `output/screenshots/` (Jobs, Stages, détail du stage de shuffle, liste SQL, graphes des deux jointures). Sur la page Stages, le Sort-Merge Join écrit 2,8 Mio de shuffle depuis la table des incidents, alors que la Broadcast Join n'écrit que 586 octets : seul le résultat agrégé (8 lignes) est redistribué. Les graphes SQL montrent `Exchange` + `Sort` + `SortMergeJoin` d'un côté, et `BroadcastExchange` (434 lignes) + `BroadcastHashJoin` de l'autre.

![Spark UI — Stages](output/screenshots/02_spark_ui_stages.png)
![Spark UI — Broadcast Join](output/screenshots/06_spark_ui_sql_broadcast_join.png)

**Conclusion de performance.**
* `local[*]` est environ 2,8 fois plus rapide que `local[1]` sur 4 cœurs. Le gain n'est pas linéaire : le CSV n'a que 4 partitions de lecture et une partie du travail reste séquentielle.
* Parquet est environ 5,4 fois plus rapide que le CSV sur les mêmes données : lecture de 2 colonnes sur 21 (`ReadSchema`), filtre poussé au lecteur (`PushedFilters`), compression.
* Le cache divise par 13 le temps de 3 requêtes qui réutilisent un sous-ensemble coûteux à recalculer (`InMemoryTableScan`). Le coût de mise en cache (2,76 s) est amorti dès la première série.
* 200 partitions de shuffle pour environ 650 groupes, c'est 205 tâches minuscules : environ 3,4 fois plus lent que 16 partitions (sans AQE).
* Le partitionnement par année n'apporte qu'un gain négligeable ici (0,113 s contre 0,120 s, dans la marge de bruit), malgré `PartitionFilters: year = 2025` : 5 années seulement, et des statistiques min/max Parquet déjà efficaces.
* La Broadcast Join évite la redistribution du grand côté : 0 Mo de shuffle contre 2,9 Mo, 4 stages au lieu de 9, environ 3,0 fois plus rapide.

**Limites.** Une seule machine sans réseau réel, des temps inférieurs à la seconde donc sensibles au bruit (voir les écarts-types), le cache du système d'exploitation, et des données qui tiennent en mémoire. Ces conclusions ne se généralisent pas telles quelles à un cluster. Les temps changent d'une exécution et d'une machine à l'autre ; ce tableau correspond à l'exécution du notebook remis (`output/logs/t8_benchmark_table.md`).

## 11. Task 9 — Analyse spécialisée : Incident Pattern Analysis

**Méthode.** On compare la **composition** (part de chaque catégorie) et le **profil horaire** de chaque district entre P1 (2021–2022) et P2 (2024–2025), deux blocs de 24 mois. L'écart entre deux répartitions est mesuré par la **distance de variation totale** (TVD = ½ Σ |écart de parts|). On compare ensuite les classements par volume et par taux pour 1 000 habitants (77 aires, population ACS) et on mesure la saisonnalité par catégorie (indice 100 = mois moyen).

![Volume et composition](output/figures/t9_01_district_change_map.png)
![Volumes contre taux](output/figures/t9_03_volume_vs_rate.png)

Autres figures : `t9_02_hourly_profiles.png`, `t9_04_seasonality.png`.

**Réponses aux questions métier :**

1. **Catégories dominantes par district.** En 2024–2025, *theft* est n°1 dans 13 districts et *battery* dans 9. On voit un profil « vols » au centre et au nord (018 : 40,6 % de vols, top 3 = 64 % avec les fraudes) et un profil « violences physiques » au sud et à l'ouest (environ 20 à 25 % de *battery*, mix plus diversifié). Le 011 Harrison est le seul district avec les stupéfiants dans son top 3.
2. **Districts qui changent le plus.** En volume : 001 Central (+28 %), 012 Near West (+23 %), 019, 002 et 017 (+20 à +21 %), contre +10,5 % pour la ville. En composition, à volume presque stable : 010 Ogden (TVD 0,082), 005 Calumet (0,081), 015 Austin (0,070). À Ogden et Calumet, les infractions liées aux armes reculent (−2,9 et −3,6 points) ; à Ogden et Austin, les stupéfiants progressent (+3,7 et +2,7 points). Le 014 Shakespeare change sur les deux plans (+19 %, TVD 0,081).
3. **Heure et jour.** Le rythme est commun à toute la ville : creux à 5 h, pic vers 15 h en semaine, décalage nocturne le week-end. Le district 001 Central s'écarte le plus de ce rythme (44 % des incidents entre 9 h et 17 h contre 39 % pour la ville, 20 % la nuit contre 26 %) ; le 018 a la plus forte part de week-end (33 %). Saisonnalité : homicides et violences armées culminent en juin-juillet (amplitude 1,9), les vols de véhicules et cambriolages en octobre, les stupéfiants en février-mars ; les fraudes sont presque plates (1,3).
4. **Taux contre volumes.** Oui, les résultats changent. Corrélation de rang de 0,46 (0,57 pour les violences) ; seulement 3 aires communes aux deux top 10. Les petites aires du South et West Side passent en tête en taux (Fuller Park : 304 incidents par an pour 1 000 habitants ; West Garfield Park : 238,5 ; Englewood : 233). En volume, ce sont les grandes aires peuplées. Le taux du Loop et du Near North Side est surestimé, car leur population de jour (travailleurs, touristes) n'est pas résidente.
5. **Limites.** Voir la section suivante.

## 12. Limites et menaces à la validité

- **Qualité et couverture :** les données décrivent des incidents **enregistrés**, pas tous les faits commis. Les faits non signalés manquent, et les infractions constatées par la police (stupéfiants, armes) dépendent de l'activité policière.
- **Valeurs manquantes et biais :** 1,7 % sans coordonnées, surtout des faits sensibles ; 6,5 % d'heures par défaut et un excès de dates au 1er du mois. Ces cas sont exclus des analyses horaires, ce qui sous-représente les fraudes dans ces analyses.
- **Choix des périodes et des seuils :** 2021 est une année COVID (base basse) ; les seuils de 500 et 1 000 incidents influencent les classements de taux.
- **Limites des indicateurs :** une seule population (ACS 2023) pour 5 ans, sans population présente en journée ; la TVD mesure l'ampleur d'un changement de composition, pas sa direction.
- **Environnement d'exécution :** une seule machine en mode local, des mesures courtes et bruitées (Task 8).
- **Ce que les données ne permettent pas de conclure :** aucune causalité (une corrélation lieu × catégorie n'explique rien), aucune prédiction individuelle, aucun jugement sur les habitants d'un quartier.

## 13. Contributions individuelles

| Membre | Tâches | Contribution précise |
|---|---|---|
| LACHEHEB Lamia (unique membre) | 1 à 9 | Téléchargement et documentation des données ; nettoyage (règles R1 à R7) et Parquet ; filtres et cas extrêmes ; agrégations ; 5 jointures avec contrôles de clés ; 4 requêtes Spark SQL et comparaison DataFrame ; 12 figures ; 3 analyses Window ; 6 expériences de performance avec plans et captures Spark UI ; analyse spécialisée (TVD, taux pour 1 000 habitants, saisonnalité) ; rapport. |

Le détail des commits et des Pull Requests est visible dans l'historique du dépôt GitHub : une branche et une Pull Request par tâche (`task-1` à `task-9`, puis `rapport-final`). Le groupe n'ayant qu'un membre, aucune relecture par un autre membre n'était possible : chaque Pull Request a été relue puis fusionnée par l'unique membre du groupe.

## 14. Conclusion générale

Les incidents enregistrés à Chicago évoluent selon trois logiques. **Géographique :** un clivage stable entre vols au centre et au nord, et violences physiques au sud et à l'ouest. **Temporelle :** reprise post-COVID jusqu'en 2023 (vague de vols de véhicules), recul en 2025, forte saisonnalité estivale. **Circonstancielle :** un rythme horaire commun, amplifié en journée au centre-ville, et un taux d'arrestation qui dépend du mode de découverte de l'infraction.

**Les trois résultats les plus importants :**
1. Volumes et taux classent les quartiers différemment (corrélation de rang de 0,46).
2. Certains districts changent de composition sans changer de volume (moins d'infractions liées aux armes).
3. La détection des heures et dates par défaut est indispensable à toute analyse horaire.

**Piste d'amélioration :** utiliser une population présente en journée pour le centre-ville et étendre l'analyse à l'historique 2001–2025.

## 15. Checklist avant remise

- [x] Le dataset et sa source sont documentés (section 2, `output/logs/download_log.json`).
- [x] Les données brutes ne sont pas dans Git (`.gitignore`).
- [x] Le notebook s'exécute de haut en bas.
- [x] Les neuf tâches sont traitées.
- [x] Les résultats du rapport correspondent au notebook.
- [x] L'expérience de performance comporte trois exécutions par configuration.
- [x] Les graphiques sont dans `output/figures/` et les plans d'exécution dans `output/logs/`.
- [x] Les captures Spark UI sont dans `output/screenshots/`.
- [x] Les commits et Pull Requests montrent le travail réalisé (groupe d'un seul membre).
- [x] Le membre du groupe sait expliquer l'ensemble du pipeline.

---

### Organisation du dépôt

```text
crime-intelligence-group-2/
├── README.md                     # ce rapport
├── report.pdf                    # ce rapport en PDF
├── requirements.txt
├── notebooks/
│   └── Crime_Intelligence_Group2.ipynb
├── src/
│   ├── download_data.py          # téléchargement reproductible des 5 fichiers
│   ├── crime_pipeline.py         # Task 1 en script autonome (nettoyage + Parquet)
│   └── spark_ui_screenshots.py   # captures Spark UI de la Task 8
├── output/
│   ├── figures/                  # 12 figures (Tasks 6 à 9)
│   ├── logs/                     # dictionnaire de données, tableaux de résultats, plans d'exécution, mesures Task 8
│   └── screenshots/              # captures Spark UI
├── data/                         # local uniquement, ignoré par Git
└── .gitignore
```
