# `docs/` --- copies de B32-D0 et B32-D1

Ce dossier contient des **copies** des documents de spécification, pour que le
code de `system/` soit autonome : son dépôt n'a besoin ni de `step-0/` ni de `step-1/`.

| Copie | Original |
| --- | --- |
| `fraud-2-project--d0-requirements.md` | `step-0/` |
| `fraud-2-project--d1-data-infrastructure.md` | `step-1/` |
| `annexes/fraud-2-project--d1-annexe-a--principes.md` | `step-1/annexes/` |
| `annexes/fraud-2-project--d1-annexe-b--gouvernance.md` | `step-1/annexes/` |
| `annexes/fraud-2-project--d1-annexe-c--transformations.md` | `step-1/annexes/` |

- **On n'édite pas ces copies** : on édite l'original, puis on recopie
  (depuis `system\`) :

  ```powershell
  Copy-Item ..\..\step-0\fraud-2-project--d0-requirements.md docs\
  Copy-Item ..\..\step-1\fraud-2-project--d1-data-infrastructure.md docs\
  Copy-Item ..\..\step-1\annexes\fraud-2-project--d1-annexe-*.md docs\annexes\ -Exclude *.bak
  ```

- **Une copie ne peut pas dériver** : `tests/test_docs.py` exige qu'elle soit
  identique à son original, partout où l'original existe (il est absent d'une
  dépôt de `system/` seul, et le test s'y ignore).
- **Les marques de couverture** de ces documents (`<!-- Covers: … -->` sous un
  titre, et `covers/…` dans le front-matter) sont lues par
  `tools/build_traceability.py`, qui lit aussi les exigences dans la copie de D0.
- **Les diagrammes que D0 et D1 intègrent** (`![[diagrams/…]]`) sont copiés
  dans `diagrams/`, au même chemin relatif : chaque source Mermaid (`.md`) avec
  son rendu (`.svg`), les trois légendes de D1 et le schéma d'exemple de D0. Hors d'Obsidian (GitHub, un juré), le
  `.svg` montre la figure. `tests/test_docs.py` exige qu'ils soient tous là,
  qu'il n'y en ait pas d'autres, et qu'ils soient identiques à leur original
  (`step-0/diagrams/` pour D0, `step-1/diagrams/` pour D1). Ils ne portent aucune marque de couverture et la matrice
  ne les lit pas. Pour les recopier tous (depuis `system\`) :

  ```powershell
  Get-ChildItem docs\diagrams -File -Exclude *.bak | ForEach-Object {
      foreach ($step in 'step-0', 'step-1') {
          $original = "..\..\$step\diagrams\$($_.Name)"
          if (Test-Path $original) { Copy-Item $original docs\diagrams\ }
      }
  }
  ```

  Un diagramme nouvellement intégré à D1 : le test nomme le fichier manquant et
  la commande qui le copie.
