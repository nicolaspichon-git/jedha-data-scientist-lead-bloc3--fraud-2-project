Les rapports du matin, à raison d'un fichier par journée couverte.

Produit par _dag_daily_.

Le chemin est déclaré dans _governance.yml_, sous _report.root_, et commence toujours par `runtime/` : un seul montage, `./runtime:/opt/project/runtime`, couvre tout ce que la pile écrit. Le tableau de bord monte ce dossier en lecture seule.

Un chemin déclaré hors de `runtime/` ne serait pas monté, et l'écriture échouerait (`PermissionError`). Le test `tests/test_mounts.py` vérifie cette règle.
