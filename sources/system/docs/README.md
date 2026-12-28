*AUTOMATIC FRAUD DETECTION* PROJECT (2)
===
`system/docs/` :  `README`
---

Ce dossier contient des **copies** des documents de spécification \[B32-D0\] et d'architecture  \[B32-D1\].

| Copie | Original |
| --- | --- |
| `fraud-2-project--d0-requirements.md` | `step-0/` |
| `fraud-2-project--d1-data-infrastructure.md` | `step-1/` |
| `annexes/fraud-2-project--d1-annexe-a--principes.md` | `step-1/annexes/` |
| `annexes/fraud-2-project--d1-annexe-b--gouvernance.md` | `step-1/annexes/` |
| `annexes/fraud-2-project--d1-annexe-c--transformations.md` | `step-1/annexes/` |
| `annexes/fraud-2-project--d1-annexe-d--idempotences.md` | `step-1/annexes/` |

- **Copie** : Recopie des documents depuis `[...]\step-2\system\`  :

  ```powershell
  Copy-Item ..\..\step-0\fraud-2-project--d0-requirements.md docs\
  Copy-Item ..\..\step-1\fraud-2-project--d1-data-infrastructure.md docs\
  Copy-Item ..\..\step-1\annexes\fraud-2-project--d1-annexe-*.md docs\annexes\ -Exclude *.bak
  ```

- **Contrôle des copies** : `tests/test_docs.py` exige que chacune soit identique à son original, partout où l'original existe (il est absent d'un dépôt de `system/` seul, et le test s'y ignore).
- 
- **Les marques de couverture** de ces documents (`<!-- Covers: … -->` sous un titre, et `covers/…` dans le front-matter) sont lues par `tools/build_traceability.py`, qui lit aussi les exigences dans la copie de D0.

- **Les diagrammes de D0 et D1** sont copiés dans `diagrams/`, au même chemin relatif : chaque source Mermaid (`.md`) avec son rendu (`.svg`), les trois légendes de D1 et le schéma d'exemple de D0. Hors d'Obsidian (GitHub, un juré), le  `.svg` montre la figure. `tests/test_docs.py` exige qu'ils soient tous là,  qu'il n'y en ait pas d'autres, et qu'ils soient identiques à leur original (`step-0/diagrams/` pour D0, `step-1/diagrams/` pour D1). Ils ne portent aucune marque de couverture et la matrice ne les lit pas. Pour les recopier tous (depuis `system\`) :

  ```powershell
  Get-ChildItem docs\diagrams -File -Exclude *.bak | ForEach-Object {
      foreach ($step in 'step-0', 'step-1') {
          $original = "..\..\$step\diagrams\$($_.Name)"
          if (Test-Path $original) { Copy-Item $original docs\diagrams\ }
      }
  }
  ```

  Dans le cas d'un nouveau diagramme dans D1 : le test nomme le fichier manquant et
  la commande qui le copie.
