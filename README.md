# Olist Ecommerce DataOps

Projet de Data Engineering et DataOps consacré au traitement et à l'analyse du dataset public Olist Brazilian E-Commerce.

## 1. Objectif

Construire une chaîne de traitement fiable, de l'ingestion des fichiers CSV à la modélisation analytique et à l'audit financier.

## 2. Architecture Medallion

```text
Olist CSV
   |
   v
BRONZE - Ingestion et stockage Parquet
   |
   v
SILVER - Nettoyage, typage et qualité
   |
   v
GOLD - Modèle analytique en étoile
   |
   v
AUDIT - Réconciliation financière
```

## 3. Technologies

- Python 3.12.3
- Apache Spark / PySpark 3.5.3
- Java OpenJDK 11
- Parquet
- Ubuntu 24.04 sous WSL2
- Git

Exécution Spark locale avec `local[2]`.

## 4. Données sources

Neuf fichiers CSV Olist : customers, geolocation, orders, order items, payments, reviews, products, sellers et product category translation.

Emplacement attendu : `data/raw/`.

## 5. Couches de données

### Bronze
Ingestion des neuf fichiers CSV et conversion en Parquet.

Volume total : **1 550 922 lignes**.

### Silver
Nettoyage, conversion des types, contrôle des clés et détection des doublons. Les avis utilisent la clé composite `review_id + order_id`.

### Gold
Modèle analytique en étoile.

Dimensions :
- `dim_customers`
- `dim_products`
- `dim_sellers`
- `dim_geolocation`
- `dim_date`

Tables de faits :
- `fact_orders`
- `fact_order_items`
- `fact_payments`
- `fact_reviews`

Les agrégations des articles, paiements et avis sont réalisées séparément avant les jointures au niveau commande afin d'éviter les multiplications de lignes.

### Audit
Réconciliation indépendante des montants des commandes, articles, transport et paiements. Les anomalies sont classifiées sans correction automatique.

## 6. Résultats Gold

| Table | Lignes |
|---|---:|
| dim_customers | 99 441 |
| dim_products | 32 951 |
| dim_sellers | 3 095 |
| dim_geolocation | 19 015 |
| dim_date | 773 |
| fact_orders | 99 441 |
| fact_order_items | 112 650 |
| fact_payments | 103 886 |
| fact_reviews | 99 224 |

Les contrôles indépendants ont confirmé les volumes attendus, l'absence de clés nulles et l'unicité des clés définies.

## 7. Audit financier

| Indicateur | Montant |
|---|---:|
| Marchandises | 13 591 643,70 BRL |
| Transport | 2 251 909,54 BRL |
| Articles + transport | 15 843 553,24 BRL |
| Paiements enregistrés | 16 008 872,12 BRL |
| Écart global | 165 318,88 BRL |

| Catégorie | Commandes |
|---|---:|
| ARTICLE_SANS_PAIEMENT | 1 |
| PAIEMENT_INFERIEUR | 39 |
| PAIEMENT_SANS_ARTICLE | 775 |
| PAIEMENT_SUPERIEUR | 264 |
| CONFORME | 98 362 |

Ces écarts ne constituent pas une preuve de fraude ou de remboursement. Le dataset ne fournit pas de registre complet des remboursements et autorisations de paiement. Il ne contient pas non plus les coûts nécessaires au calcul d'une marge bénéficiaire réelle.

## 8. Structure du projet

```text
ecommerce-dataops/
├── data/
│   └── raw/
├── pipelines/
│   ├── bronze.py
│   ├── bronze_corrected.py
│   ├── silver.py
│   ├── silver_corrected.py
│   ├── gold.py
│   └── audit.py
├── configs/
├── logs/
├── monitoring/
├── quality/
├── tests/
└── README.md
```

Les dossiers et fichiers de configuration, tests, monitoring et Docker présents dans le dépôt restent à compléter.

## 9. Environnement d'exécution

Activer l'environnement virtuel :

```bash
source /home/hp/venvs/ecommerce-dataops/bin/activate
```

Se placer dans le projet :

```bash
cd /mnt/c/Users/hp/Desktop/ecommerce-dataops/ecommerce-dataops
```

Vérifier les versions :

```bash
python --version
java -version
python -c "import pyspark; print(pyspark.__version__)"
```

## 10. Exécution des pipelines

Exécuter dans cet ordre, uniquement lorsque les répertoires de sortie n'existent pas déjà :

```bash
python pipelines/bronze_corrected.py
python pipelines/silver_corrected.py
python pipelines/gold.py
python pipelines/audit.py
```

## 11. Stockage des résultats

Les données produites sont stockées hors du dépôt :

```text
/home/hp/ecommerce-dataops-storage/
├── bronze_corrected/
├── silver_corrected/
├── gold/
└── audit/
```

Les pipelines protègent les résultats existants et refusent leur écrasement automatique.

## 12. Contrôles qualité

- Contrôle des clés nulles et des doublons.
- Validation des conversions de types.
- Vérification des volumes.
- Contrôle des relations entre commandes, articles, paiements et avis.
- Réconciliation indépendante des montants financiers.
- Préservation des données existantes.

## 13. Perspectives d'évolution

- Tests automatisés avec Pytest.
- Gestion centralisée des dépendances.
- Configuration externe des pipelines.
- Orchestration avec Apache Airflow.
- Monitoring et métriques.
- Industrialisation Docker.
- Visualisation BI.

Ces fonctionnalités sont des évolutions envisagées, pas des composants déjà opérationnels.

## Auteur

Projet Data Engineering / DataOps sur le dataset public Olist Brazilian E-Commerce.

Domaines : Data Engineering, DataOps, PySpark, Apache Spark, Data Quality, Data Modeling et Financial Reconciliation.

## 14. Environnement technique

- Python 3.12.3
- PySpark 3.5.3
- Java OpenJDK 11
- Ubuntu 24.04 sous WSL2

### Stockage des résultats

Les données traitées sont conservées localement dans :

`/home/hp/ecommerce-dataops-storage/`

Les couches disponibles sont :
- Bronze corrigée
- Silver corrigée
- Gold
- Audit

### Sécurité des traitements

Les pipelines vérifient l'existence des destinations avant toute écriture et refusent l'écrasement automatique des résultats existants.