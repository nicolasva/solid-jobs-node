# Changelog

## 0.3.0

Mettez à jour la gemme en même temps : `gem install solid-redis` (2.0 ou plus). Lisez aussi le deuxième point de « Changé ».

### Sécurité

- Corrige un défaut de sécurité dans la connexion au sidecar, présent dans les versions précédentes. Mettez à jour sans attendre.

### Ajouté

- **Choix entre Redis et SolidEngine**, pour tout ou file par file : `config.backend`, `config.url`, `config.backends`,
  `config.channelBackends`, et les options `--backend` et `--engine-url`. Avec SolidEngine seul, ni Redis ni Ruby ne sont nécessaires.
  Voir « Redis ou SolidEngine » dans le README. Client SolidEngine natif (`Backends.SolidEngine`).
- Un backend Redis peut avoir sa propre `url`, pour publier vers un autre Redis. Un serveur dont l'un des channels est dans un autre
  Redis que le sien ne démarre pas et dit pourquoi : il ne lirait jamais ces jobs.
- `HeldTasks` : les jobs arrivés à échéance dont la file est partie vers un autre backend. `QuarantinedTasks` : les membres illisibles
  mis de côté par le scheduler. `Counters#held` et `#quarantined`, `report.quarantined` dans `IntegrityCheck`, événements
  `job.promotion_blocked` et `job.quarantined`.
- `redisPool.idempotentCall` : une écriture qui peut tourner deux fois, et qui est donc renvoyée si sa réponse se perd.
- `server.abandoned` : ce que `stop()` n'a pas pu arrêter.

### Changé

- **`solid-redis` 2.0 est nécessaire** (`gem "solid-redis", "~> 2.0"`). Les scripts Lua sont ceux de SolidJobs 0.7.0 pour Ruby.
- **Quand la réponse de Redis se perd, `enqueue` lève une erreur** (`RedisConnectionError`, `outcomeUnknown` vaut `true`) alors que le job est
  peut-être enregistré. Avant, l'écriture était renvoyée en cachette et le job pouvait être rangé deux fois. Voir « Quand la réponse de
  Redis se perd » dans le README.
- Les intercepteurs de publication ne s'exécutent plus une seconde fois quand un job planifié arrive à échéance.
- Un texte coupé au milieu d'un emoji et des arguments imbriqués sur plus de 998 niveaux sont refusés à la publication : le job était
  accepté, puis perdu quand un worker le prenait.
- Quand un worker reste bloqué dans du code natif, la commande le signale et se termine de force (statut 137) au lieu d'attendre.

### Corrigé

- Un job planifié n'est plus perdu si la connexion à Redis se coupe pendant que le scheduler le déplace. Avant, il était retiré, puis republié.
- Un job n'est plus relancé parce que Redis était absent au moment de le confirmer : le worker répète la confirmation.
- Une erreur de Redis (`LOADING` après un redémarrage, `READONLY`, `OOM`, droit ACL manquant) n'arrête plus un worker ni le heartbeat.
- `systemctl stop`, Heroku et Ctrl-C envoient le signal d'arrêt à tous les processus à la fois : le sidecar s'arrêtait avant le serveur, et les
  jobs qui se terminaient ne pouvaient plus être confirmés. Ils étaient relancés ailleurs.
- Un membre planifié illisible, une file cassée ou une erreur de récupération n'arrêtent plus le scheduler.
- Un job dont le programme de publication a disparu en cours de route ne bloque plus sa file pendant 30 secondes.
- La récupération et la promotion rendent le job tel qu'il a été écrit : les grands entiers et les listes vides ne changent plus.
- `requeue` publie le job avant de le retirer : une coupure entre les deux n'en perd plus.
- Un programme qui ne fait que publier relance son sidecar mort. Avant, toutes ses publications échouaient jusqu'à son redémarrage.
- `retryDelay` qui renvoie `NaN` ou l'infini, ou une erreur dont le message est illisible, ne cassent plus le traitement de l'échec.
- Arrêt : tous les workers partagent un seul délai, le heartbeat s'arrête en dernier, et aucun job n'est rendu à sa file tant qu'un worker peut
  encore l'exécuter.

## 0.2.0

Code de la release `v0.2.0` sur GitHub. npm le distribue sous le numéro 0.1.0 : la 0.2.0 n'existe pas sur npm.

- `--gateway-processes` : défaut automatique `min(concurrence, 4)` (1 avec `--warm-ipc`).
- Supervision des sidecars : un sidecar mort est relancé sur la même socket ; les workers se reconnectent seuls.
- Option `--prefetch` / `SOLID_JOBS_PREFETCH` : deuxième slot de réservation indépendant par worker (au plus un job
  supplémentaire détenu, fencing et récupération inchangés). Désactivé par défaut.
- Sondage adaptatif des files vides (5 ms doublés jusqu'à 250 ms, avec jitter) à la place d'un sommeil fixe de 250 ms.
- Prefetch : la réservation anticipée est écrite avant l'exécution du job (un tour de boucle). Auparavant, un job
  synchrone la retardait jusqu'à sa fin (25 % de successeurs déjà réservés, ~100 % désormais).
- Messages `work`/`done` regroupés vers le thread principal.

## 0.1.0

- Premier portage Node.js de solid-jobs : `worker_threads` (un thread V8 par worker), API `Task` async/await,
  CLI `solid-jobs-node`.
- Redis passe exclusivement par le sidecar Ruby `solid-redis` (socket Unix 0600, répertoire 0700, JSON par ligne).
- Mêmes scripts Lua et mêmes clés Redis que les ports Ruby et Python : réservation atomique avec fencing token,
  ACK différé fusionné avec la réservation suivante, récupération des claims de nœuds morts, heartbeat, timer.
- Option `--gateway-processes N` : N sidecars Ruby indépendants, un worker par sidecar (`worker % N`).
- Option `--warm-ipc` : connexion unique multiplexée par le thread principal (`lib/warm_ipc.js`).
- Un thread worker qui plante est relancé avec le même identifiant et reprend son claim (at-least-once).
