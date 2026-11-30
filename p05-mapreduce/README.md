# P05 - Jobs Hadoop MapReduce (Java)

## Compiler (sans installer Java ni Maven : via Docker)

Depuis `C:\big_data_proj` dans PowerShell :

```
docker run --rm -v "${PWD}\p05-mapreduce:/app" -v p05-maven:/root/.m2 -w /app maven:3.9-eclipse-temurin-11 mvn -q package
```

Resultat : `p05-mapreduce\target\p05-mapreduce.jar` (visible dans le conteneur namenode sous `/projet/p05-mapreduce/target/`).

## MR1 - Frequences lexicales par produit

- Classe : `p05.mr1.FrequencesProduitTerme`
- Entree : `review_key \t parent_asin \t termes` (silver tokens)
- Sortie : `parent_asin \t terme \t tf_raw`
- Combiner : meme classe que le Reducer (addition associative et commutative)
- Partitioner : HashPartitioner par defaut sur la cle (produit, terme), qui repartit
  les termes d'un produit tres commente sur plusieurs reducers (limite le skew)
- Controles : compteur `TOKENS_EMIS` = `total_tokens` du manifeste silver ;
  somme des `tf_raw` = `TOKENS_EMIS` ; corpus jouet identique a `donnees-test/mr1_attendu.tsv`
- Sortie existante : le job refuse de l'ecraser

```
docker exec namenode yarn jar /projet/p05-mapreduce/target/p05-mapreduce.jar p05.mr1.FrequencesProduitTerme <entree> <sortie>
```

## MR2 - TF-IDF par produit (apres succes de MR1)

- Classe : `p05.mr2.TfIdfProduit`
- Entree : sortie de MR1 (`parent_asin \t terme \t tf_raw`)
- Parametre : `-D p05.N=<N>` avec N = `N_produits_avec_document_textuel` du `manifeste.json` du lot silver
- Sortie : `parent_asin \t terme \t tf_raw \t df \t N \t tfidf`
- Formule : `tfidf = (1 + ln(tf_raw)) * ln((N + 1) / (df + 1))` (IDF lisse)
- Pas de Combiner : le Reducer doit voir tous les produits d'un terme pour calculer df
- Controles : `1 <= df <= N`, aucun TF-IDF NaN/infini, aucun doublon produit-terme ;
  le job sort en erreur (code 4) si un controle echoue ; produits tries par terme -> sortie reproductible

```
docker exec namenode yarn jar /projet/p05-mapreduce/target/p05-mapreduce.jar p05.mr2.TfIdfProduit -D p05.N=<N> <sortie MR1> <sortie MR2>
```

## MR3 - Tendances mensuelles par produit

- Classe : `p05.mr3.TendancesMensuelles`
- Entree : silver notes (`review_key \t parent_asin \t AAAA-MM \t note`)
- Sortie : `parent_asin \t mois \t nb_avis \t somme_notes \t moyenne \t nb_bas \t nb_neutre \t nb_haut`
- Valeur composite `StatsNotes` (Writable) : effectif, somme, 3 classes (1-2 / 3 / 4-5)
- Combiner : additionne effectifs, sommes et classes (jamais de moyenne de moyennes) ;
  la moyenne est calculee une seule fois dans le Reducer
- Controles : lignes malformees, mois invalides, notes hors [1,5] comptes et rejetes ;
  bas + neutre + haut = effectif ; moyenne dans [1,5] ; total `AVIS_AGREGES` = `avis_retenus_notes` du manifeste
- Un mois sans avis n'a pas de ligne (absence, pas note nulle)

```
docker exec namenode yarn jar /projet/p05-mapreduce/target/p05-mapreduce.jar p05.mr3.TendancesMensuelles <entree notes> <sortie>
```

## Corpus jouet (avis inventes, identifies comme tests)

`donnees-test/notes_jouet.tsv` : 7 notes valides sur 3 produits et 3 mois, plus 1 mois invalide,
1 note hors bornes et 1 ligne malformee. `donnees-test/mr3_attendu.tsv` : sortie attendue.
`donnees-test/avis_jouet.jsonl.gz` : 9 avis bruts (JSON invalide, produit absent, note 9, texte vide,
doublon, HTML, negations, accents) pour tester le preparateur ; sorties attendues
`prep_tokens_attendu.tsv` et `prep_notes_attendu.tsv`.

`donnees-test/tokens_jouet.tsv` : 3 produits fictifs (PTEST1-3), 6 avis, 1 ligne malformee volontaire.
`donnees-test/mr1_attendu.tsv` : sortie MR1 attendue calculee a la main (16 couples, 22 tokens).
`donnees-test/mr2_attendu.tsv` : sortie MR2 attendue pour N = 3 (terme commun `quiet` -> 0 ;
terme propre a un produit `door` -> 1,454647).
