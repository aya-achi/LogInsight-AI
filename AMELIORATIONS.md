# LogInsight AI — améliorations (audit du 26/11/2026)

Ce document décrit les corrections apportées après l'audit du projet au
regard du cahier des charges (CDC v1.0). Il est séparé de la description
des fonctionnalités existantes (`README.md`, `README_IA.md`), comme le
demande le CDC §14. Les modèles IA, leurs paramètres et leurs résultats
n'ont pas été modifiés ; le pipeline Big Data, le consumer streaming,
les offsets Kafka et les tables du socle non plus.

## 1. Problèmes détectés

| Priorité | Problème | CDC |
|---|---|---|
| Critique | Les 34 470 lignes non parsées étaient présentées comme des « lignes de continuation ». Mesure Impala : **toutes** sont des enregistrements BGL complets **sans message** (9 champs, le parseur en exige 10 avec un contenu non vide). | 6.2, 7.4 |
| Critique | Un clic sur un « type d'événement » lançait une recherche plein texte au lieu de filtrer la colonne `type` : le nombre de résultats ne correspondait pas à la barre cliquée. | 7.3, 12.2 |
| Critique | Filtre « Nœud » limité aux 200 premiers nœuds par ordre alphabétique (69 252 nœuds). | 7.3 |
| Élevée | Explorateur : heure affichée « 2006-01-04-08 00.05 », nœud tronqué par le début (rack perdu). | 7.3 |
| Élevée | Répartition par niveau illisible (libellés superposés, petits niveaux invisibles, valeurs hors référentiel mélangées aux niveaux). | 7.2, 9.2 |
| Élevée | Barre de filtres affichée sur le Streaming Monitor, où aucun filtre ne s'applique. | 9.3 |
| Élevée | Table partitionnée décrite « flux live » ; filtres de date sans effet sur les partitions. | 3.2, 6.4 |
| Élevée | Vue d'ensemble sans indicateurs de qualité ni état du streaming. | 7.1 |
| Élevée | Pas de comparaison des tendances dans l'analyse des événements. | 7.2 |
| Élevée | Pas de passage d'un résultat IA (minute, incident, template) aux logs correspondants. | 8.1, 8.2, 8.4 |
| Élevée | Minutes IA en UTC (epoch BGL) et autres vues en heure locale du log (UTC−7/−8), sans mention. | 10, 9.3 |
| Élevée | Noms de familles générés par un LLM présentés sans réserve. | 8.2 |
| Élevée | `/api/overview` en erreur 500 intermittente : la requête combinait 3 `COUNT(DISTINCT)` (réservation 328 Mo) alors que le démon Impala (`mem_limit` 1,5 Go, ~1 Go consommé au repos) n'a que 400 à 480 Mo libres. | 10.1 |
| Moyenne | 6 indicateurs sur une grille de 5 colonnes (6ᵉ isolé). | 9.2 |
| Moyenne | Axe Y des petites séries arrondi à l'entier (« 1, 1, 1, 0, 0 »). | 7.2 |
| Moyenne | `NULL` (texte présent dans le log) et valeur absente affichés sans distinction. | 9.2 |
| Moyenne | `/api/logs` en erreur 500 si `page`/`size` n'est pas numérique. | 10.1 |
| Moyenne | `loadCurrentView()` sans `return` : `TypeError` à chaque clic Jour/Heure. | 10.1 |
| Faible | Débordement horizontal en mobile (barre de navigation non rétrécissable). | 9.5 |

## 2. Améliorations effectuées

**Qualité des données (6.2, 7.4)**
- Nouvelle carte « Catégories de lignes atypiques » : enregistrements sans
  message (34 470), autre format (0), lignes parsées aux champs décalés
  (316 : `Kill` 306, `microseconds` 4, `single` 4, `0x00544eb8,` 2),
  référentiel des niveaux BGL. Calcul dans Impala, sur la source ou le
  périmètre filtré.
- Libellés corrigés partout (Qualité, détail d'un log, README).

**Filtres et Explorateur (7.3)**
- Filtre « Type » ajouté ; « Nœud » en saisie libre (valeur exacte).
- Chaque barre cliquée (composant, nœud, type, étiquette, niveau) filtre la
  même colonne : nombre de résultats identique à la barre.
- Heure au format `AAAA-MM-JJ HH:MM:SS`, nœud complet, message d'état vide
  explicite, filtres actifs affichés en étiquettes retirables.

**Vue d'ensemble (7.1)** : 6 indicateurs en grille 3 × 2 (6 colonnes au-delà
de 1 600 px), répartition par niveau avec %, cartes « Qualité des
données » et « Traitement streaming » avec lien vers la vue détaillée. Les
étiquettes d'alerte restent dans l'analyse des événements (doublon retiré).

**Analyse des événements (7.2)** : évolution temporelle « Total / Par niveau »
(une courbe par niveau, légende cliquable pour masquer une série), niveaux
en barres horizontales avec %, titres précisant l'unité et l'heure locale.

**Table partitionnée (6.4)** : sur `bgl.logs_full_partitioned`, les bornes de
date sont aussi posées sur `pdate`. Juillet 2005 : 31 partitions lues sur
216 (avant : 216), résultat identique (1 667 329 lignes).

**Streaming (3.2, 7.5)** : mention « rejeu historique, pas une collecte en
temps réel » ; consumer arrêté avec lag 0 présenté comme « rejeu entièrement
persisté, pas une panne » ; barre de filtres masquée.

**Intégration IA (8.1, 8.2, 8.4)**
- « Voir les logs de cette minute » (détail d'une minute) et « Voir les
  logs » (chaque incident) ouvrent l'Explorateur sur la fenêtre epoch
  correspondante (filtre `efrom`/`eto`, UTC). Minute 2005-12-01 16:35 UTC :
  8 564 lignes, égal au total IA.
- Explorateur de familles : bouton « Logs » par template (recherche
  textuelle du plus long fragment fixe, signalée comme approchée) ; mention
  que les noms de familles sont proposés par un LLM et non validés.
- Frise : rappel « détection statistique, pas une preuve d'incident » et
  « jours et minutes en UTC » ; assistant : explication de ce que garantit
  le badge « vérifié ».

**Fiabilité et technique**
- `/api/overview` : comptes et qualité en une requête légère, puis un
  `COUNT(DISTINCT)` par requête (144 Mo au plus au lieu de 328 Mo).
  Valeurs inchangées (69 252 nœuds, 14 composants, 41 étiquettes).
- Erreurs mémoire Impala : 3 tentatives (1,5 s puis 3 s) au lieu de 2.
- `/api/logs` tolère des paramètres non numériques ; `loadCurrentView`
  renvoie sa promesse ; code mort retiré (`drawBars`, `wrapLabel`).
- Accessibilité : barres et étiquettes de filtre activables au clavier,
  contour de focus visible ; responsive : grilles et navigation revues.

## 3. Fichiers modifiés

- `dashboard/app.py` — filtres (`type`, `efrom`/`eto`, `pdate`), catégories
  de qualité, tendances par niveau, découpage de `/api/overview`, retries.
- `dashboard/static/index.html`, `app.js`, `style.css` — vues et composants.
- `README.md` — description exacte des lignes non parsées et de la table
  partitionnée.
- `AMELIORATIONS.md` — ce document.

## 4. Tests exécutés

| Test | Résultat |
|---|---|
| `sbt test` (spark-processing) | 11 tests, 2 suites, 11 réussis, 0 échec |
| Vérifications API (script : 19 endpoints + 15 contrôles métier) | 34 / 34 réussies |
| Clic type « NULL » → Explorateur | 104 215 résultats = barre |
| Minute IA → logs | 8 564 lignes = total IA, sur les deux tables |
| Contrôle visuel (Chrome) | 5 vues socle, bureau 1 440 px et 1 024 px |
| Mobile 375 px (émulation) | largeur du document = 375 px, pas de débordement |

Les contrôles métier comparent : barre cliquée = total de l'Explorateur
(type, nœud, composant), volume par niveau = répartition par niveau,
`logs_full` = table partitionnée sous les mêmes filtres, catégories de
qualité (34 470 / 0 / 316).

## 5. Points restants et décisions à prendre

- **Rapport académique** (`livrables/`) : il parle de « lignes de
  continuation » et annonce 15 tests ScalaTest (4 suites) ; le dépôt en
  contient 11 (2 suites). À corriger dans le rapport.
- **Mémoire Impala** : `mem_limit=1536m` laisse peu de marge ; les erreurs
  sont réduites mais restent possibles sous charge. Augmenter la limite
  modifierait l'infrastructure du socle : non fait, à décider.
- **Checkpoint streaming** : 1 micro-batch commité (`#0`) affiché, alors que
  le rapport cite 15 micro-batches. Valeur réelle lue sur HDFS, non
  modifiée.
- **Assistant** : sur « minutes au-dessus du seuil le 01/12/2005 », il a
  utilisé un seuil inventé (0,7) et répondu 1 au lieu de 33. Corriger
  demanderait de modifier le corpus ou le prompt du module IA : non fait.
- **Lignes aux champs décalés** (316) : visibles et expliquées ; les
  corriger demanderait de modifier le parseur Spark (socle).
