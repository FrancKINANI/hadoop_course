# 13 — Questions de révision

> [← Précédent](12-glossaire.md) · [Sommaire](../README.md)

**1. Différence entre le fichier local et le fichier HDFS ?**
Le local est sur le disque d'Ubuntu ; le HDFS est découpé en blocs répliqués
sur les DataNodes. `hdfs dfs -put` copie l'un vers l'autre, sans supprimer la
source.

**2. Qui conserve les métadonnées ? Qui conserve les blocs ?**
Le NameNode pour les métadonnées ; les DataNodes pour les blocs.

**3. Pourquoi HDFS découpe-t-il en blocs ?**
Pour répartir, répliquer, traiter en parallèle et dépasser la taille d'un
disque.

**4. Le SecondaryNameNode est-il un secours ?**
Non : il fait des checkpoints du journal du NameNode, il ne prend pas le
relais.

**5. Trois blocs sur un même DataNode = trois répliques ?**
Non : trois blocs différents avec une seule copie chacun.

**6. Rôle de YARN ?**
Attribuer les ressources (conteneurs), lancer et suivre les applications.

**7. Que produit le Mapper pour chaque token ?**
Une paire `(token, 1)`.

**8. Que fait le shuffle ?**
Il trie et regroupe les paires de même clé vers le même Reducer.

**9. Que calcule le Reducer ?**
La somme (ou l'agrégat) des valeurs d'une même clé.

**10. Pourquoi le dossier de sortie doit-il être absent ?**
Pour éviter d'écraser un résultat existant ; Hadoop refuse par sécurité.

**11. Différence `-put` / `-get` ?**
`-put` : local → HDFS. `-get` : HDFS → local.

**12. Pourquoi WordCount ne suffit-il pas pour les codes HTTP ?**
Il découpe sur les espaces et ne comprend pas les colonnes ; il confond
guillemets, URL, tailles et codes.

**13. Pourquoi tester le Mapper localement ?**
Pour vérifier le motif sur un petit extrait avant de lancer un job coûteux.

**14. Pourquoi `LC_ALL=C` ?**
Pour un tri octet par octet identique à Hadoop et la reconnaissance des mois
anglais.

**15. Pourquoi le Reducer a-t-il besoin d'une entrée triée ?**
Pour traiter les clés contiguës et n'avoir qu'un seul total en mémoire.

**16. Différence entre `matchedCount` et `modifiedCount` ?**
Le premier compte les documents trouvés ; le second ceux réellement modifiés.

**17. Pourquoi `_id` = date ?**
Pour garantir l'unicité et rendre l'import rejouable sans doublon.

**18. Pourquoi un index accélère-t-il `find({jour: ...})` ?**
Il évite le parcours complet : 6 documents examinés deviennent 1.

**19. Que fait `$group` avec `_id: null` ?**
Il réunit tous les documents en un seul groupe pour calculer des agrégats
globaux.

**20. Pourquoi `$match` avant `$group` ?**
Pour réduire le nombre de documents avant l'agrégation.

**21. Pourquoi 1 891 714 paires pour 1 891 715 lignes ?**
Une ligne n'a pas produit de paire (vide ou non conforme au motif).

**22. Pourquoi la somme par jour égale-t-elle la somme par heure ?**
Les deux Mappers retiennent les mêmes lignes ; seule la clé change.

**23. Un fichier de 10 Mio avec des blocs de 4 Mio fait-il 3 blocs ?**
Oui : 4 + 4 + 2 Mio.

**24. Demander une réplication 2 sur un seul DataNode donne-t-il 2 copies ?**
Non : la cible est 2, la réalité est 1. `fsck` le montre.

**25. Pourquoi Hadoop puis MongoDB ?**
Hadoop pour le calcul batch massif ; MongoDB pour l'interrogation interactive
du résultat.

---

- **HDFS = stockage**, **MapReduce = calcul**, **YARN = ressources**.
- Un fichier HDFS est une suite de **blocs** ; la **réplication** est par bloc.
- MapReduce transforme tout en **clé → valeur**, puis regroupe par clé.
- Le **shuffle** est le pont entre Map et Reduce ; il trie et rapproche les
  clés.
- **Hadoop Streaming** permet d'écrire Map/Reduce en Python avec un contrat
  simple : stdin → `clé<TAB>valeur` → stdout.
- Toujours **tester localement** un Mapper sur un extrait avant le cluster.
- **MongoDB** stocke des **documents** ; `_id` est unique et indexé.
- Un **index** réduit les documents examinés ; il faut le justifier par
  `explain`.
- Le **pipeline d'agrégation** enchaîne `$match`, `$group`, `$project`…
- Une chaîne Big Data se **valide par les chiffres** : compteurs, sommes,
  comparaison des outils.

---

*Cours rédigé à partir des énoncés TP01–TP04 (Pr AISSA Mohamed Khalil,
ISMAGI, 2026–2027), des scripts du projet et des réponses du TP04.*

---

C'est ici que s'arrête la **partie 1**. Les concepts sont posés ; la suite du
cours montre comment ils se mettent en œuvre aujourd'hui, sans cluster Hadoop.

> [← Précédent](12-glossaire.md) · [Sommaire](../README.md) · [Suite →](14-de-hadoop-au-modern.md)
