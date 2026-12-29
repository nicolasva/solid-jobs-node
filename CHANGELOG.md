# Changelog

## 0.5.0

Avant la mise à jour, si l'utilisateur Redis de vos serveurs est limité (ACL) : permettez-lui les nouvelles clés `solid_jobs:crashes:*`. Si ses
commandes sont permises une à une, il lui faut aussi `HGETALL`, `HLEN`, `HVALS`, `HEXISTS` et `PEXPIRE` : sans elles, les jobs d'un serveur qui
a planté ne reviennent pas.

### Ajouté

- **Un job qui arrête son worker ou son serveur à chaque fois ne revient plus sans fin.** Dans Redis, il revient `maxCrashes` fois, 3 par
  défaut, puis part dans les jobs abandonnés, avec la raison et le nombre de ses crashs. `maxCrashes: null` garde l'ancien comportement.
  - Les crashs sont comptés dans Redis, une fois chacun, dans le script qui rend le job. Redémarrer tous les serveurs ne les efface pas.
  - Les autres jobs ne paient pas pour lui. Un job n'est abandonné que s'il tournait seul à son dernier crash : dès le troisième, s'il avait
    des voisins, le serveur l'exécute seul. Un job seulement préchargé (`--prefetch`) n'est pas compté.
  - Un arrêt n'est pas un crash, même si le processus est tué avant la fin de ses jobs. Un serveur qui était seulement coupé de Redis
    retire le crash.
  - Voir « Quand un job arrête son serveur à chaque fois » dans le README, aussi pour ce qu'on ne peut pas distinguer d'un crash, et pour
    SolidEngine, qui compte lui-même.
- L'événement `job.crashed`, à chaque crash d'un job dans Redis. `job.dead` arrive aussi pour un job abandonné de cette façon.
  `afterFinalFailure` n'est pas appelé dans ce cas.

### Changé

- Quand un worker s'arrête seul, son job retourne dans sa file, et le premier worker libre le prend. Il attendait le remplaçant du sien.
- Le prochain job d'un serveur peut attendre : quand un job qui a peut-être arrêté plusieurs serveurs doit tourner seul, pendant 60 secondes,
  ou plus après d'autres crashs. Un avertissement dans les logs donne son identifiant.

### Corrigé

- Les événements du scheduler (`job.recovered`, `job.quarantined`, `job.promotion_blocked`) arrivent à l'instrumenteur de l'application, et ses
  messages à son logger. Les événements étaient perdus, et les messages allaient sur la sortie d'erreur.

## 0.4.0

### Changé

- **Un serveur remplace aussi son scheduler et son heartbeat quand ils s'arrêtent seuls**, comme ses workers. Un défaut les arrêtait pour de
  bon, et le serveur continuait. Sans scheduler, aucun job planifié ni aucune reprise ne partait plus. Sans heartbeat, un autre serveur
  pouvait reprendre ses jobs en cours, qui tournaient alors deux fois.
- Quand une partie du serveur s'arrête seule, les logs donnent son nom, la raison et le job en cours, dans une seule erreur
  `has ended by itself`. Elle remplace l'avertissement `restarting worker 0`. Voir « Quand une partie du serveur s'arrête seule » dans le
  README.
- Un job dont `max_failures` ou `retry_within` est illisible ou infini, parce qu'un autre programme l'a écrit, part dans les échecs avec un
  avertissement. Un `failure_count` illisible compte pour zéro.

### Ajouté

- L'événement `worker.degraded`, émis chaque fois qu'une partie s'arrête seule. `server.stats().restarts` compte aussi le scheduler et le
  heartbeat.

### Corrigé

Un worker s'arrêtait dans ces cas, reprenait le même job et s'arrêtait encore. Il ne faisait plus rien d'autre :

- **Un job qui échoue après avoir mis dans ses arguments ce que JSON refuse** : un `BigInt`, un objet qui se contient lui-même, un `toJSON`
  qui lève une erreur, la moitié d'un emoji. Il est rangé tel qu'il a été publié.
- Une tâche qui lève une erreur illisible, par exemple `Object.create(null)` ou une erreur dont `message` lève une erreur.
- Un job dont une option de reprise est un objet, comme `{"toString": 1}`.

Et aussi :

- Un job planifié dont la file est un tel objet part en quarantaine. Il bloquait tous les suivants.
- Quand l'application arrête elle-même le serveur que reçoit son hook `startup`, la commande se termine. Elle restait, sans serveur.
- Un worker pour lequel le système n'a plus de thread est essayé à nouveau. Cette erreur arrêtait tout le serveur.

### Limite connue

- Avec Redis, un job qui arrête son worker à chaque fois revient sans fin, par exemple avec `process.exit` ou une promesse rejetée que personne
  n'attend. Voir « Quand une partie du serveur s'arrête seule » dans le README.

## 0.3.1

La 0.3.0 n'a pas été publiée : ses nouveautés sont ici. Vérifiée avec Node 20 à 26, Ruby 3.2 à 4.0, et SolidEngine 1.2.1 et 1.3.0.

Mettez à jour la gemme en même temps : `gem install solid-redis` (2.0 ou plus). Lisez aussi les trois premiers points de « Changé ».

### Sécurité

- Corrige un défaut de sécurité dans la connexion au sidecar, présent dans les versions précédentes. Mettez à jour sans attendre.

### Ajouté

- **Choix entre Redis et SolidEngine**, pour tout ou file par file : `config.backend`, `config.url`, `config.backends`,
  `config.channelBackends`, et les options `--backend` et `--engine-url`. Avec SolidEngine seul, ni Redis ni Ruby ne sont nécessaires.
  Voir « Redis ou SolidEngine » dans le README. Client SolidEngine natif (`Backends.SolidEngine`).
- Un backend Redis peut avoir sa propre `url`, pour publier vers un autre Redis. Un serveur dont l'un des channels est dans un autre
  Redis que le sien ne démarre pas et dit pourquoi : il ne lirait jamais ces jobs.
- `HeldTasks` : les jobs arrivés à échéance dont la file est partie vers un autre backend.
- `QuarantinedTasks` : ce qui n'est pas un job, mis de côté octet pour octet, qu'il vienne des jobs planifiés, d'une file ou d'un serveur
  qui a planté.
- `Counters#held` et `#quarantined`, `report.quarantined` dans `IntegrityCheck`, événements
  `job.promotion_blocked` et `job.quarantined`.
- `redisPool.idempotentCall` : une écriture qui peut tourner deux fois, et qui est donc renvoyée si sa réponse se perd.
- `server.abandoned` : ce que `stop()` n'a pas pu arrêter.

### Changé

- **`solid-redis` 2.0 est nécessaire** (`gem "solid-redis", "~> 2.0"`). Les scripts Lua sont ceux de SolidJobs 0.9.0 pour Ruby.
- **Quand la réponse de Redis se perd, `enqueue` lève une erreur** (`RedisConnectionError`, `outcomeUnknown` vaut `true`) alors que le job est
  peut-être enregistré. Avant, l'écriture était renvoyée en cachette et le job pouvait être rangé deux fois. Voir « Quand la réponse de
  Redis se perd » dans le README.
- **Les jobs d'un serveur qui a planté reviennent après 10 à 25 secondes sur le même hôte, et non plus tout de suite.** Il faut trois signes
  de vie manqués, et plus seulement un processus disparu : un serveur dans un autre conteneur du même nom d'hôte pouvait perdre des jobs
  qu'il exécutait encore. Pour les autres hôtes, c'est toujours une minute environ. Voir « Quand un serveur disparaît » dans le README.
- Un serveur qui démarre ne reprend que les jobs des serveurs plantés de son propre hôte. Son scheduler s'occupe des autres hôtes, 30 à 45
  secondes après le démarrage : il vérifie d'abord que ses propres signes de vie atteignent Redis.
- `Backends.Redis#claim` renvoie `null` tant que le job précédent qu'il a donné pour cette file n'est pas réglé. Il en donnait un second, et le
  premier ne pouvait plus être confirmé.
- Un utilisateur Redis dont les commandes sont autorisées une par une a aussi besoin de `HEXISTS`, `PTTL`, `TYPE` et `ZSCORE`, et de `HKEYS`,
  `HMGET` et `HSCAN` pour lire la quarantaine. Sans `PTTL`, les jobs d'un serveur planté ne reviennent pas ; les logs le disent.
- Les intercepteurs de publication ne s'exécutent plus une seconde fois quand un job planifié arrive à échéance.
- Un texte coupé au milieu d'un emoji et des arguments imbriqués sur plus de 998 niveaux sont refusés à la publication : le job était
  accepté, puis perdu quand un worker le prenait.
- Quand un worker reste bloqué dans du code natif, la commande le signale et se termine de force (statut 137) au lieu d'attendre.

### Corrigé

- **Une panne de Redis de plus d'une minute ne fait plus tourner deux fois les jobs en cours.** Il ne restait aucun signe de vie : chaque
  serveur croyait tous les autres morts et rendait leurs jobs à leurs files. Un redémarrage de Redis sur une sauvegarde de plus d'une minute
  avait le même effet. Un serveur plus ancien le fait encore : tous ceux de ce Redis doivent être à jour, ceux de Ruby compris.
- Un serveur dont l'horloge retarde de plus d'une minute ne se fait plus prendre ses jobs en cours : seul Redis mesure son silence.
- **Un job sans `id`, ou que Node ne sait pas lire, ne bloque plus sa file.** Le worker qui le prenait plantait en boucle et ne faisait plus
  rien d'autre. Ce job part maintenant en quarantaine.
- Une entrée qui n'est pas du JSON n'est plus supprimée : elle part en quarantaine. Si Redis le refuse, par exemple à un utilisateur sans droit
  sur `solid_jobs:quarantine:*`, elle reste dans sa file, derrière les jobs.
- Un job dont Redis ne peut pas enregistrer la réservation, ou qu'il refuse de rendre à sa file après un crash, n'est plus supprimé. Il
  n'empêche plus les autres de revenir, ni un serveur de démarrer.
- Un job ne reste plus en plan quand Redis exécute une réservation après que le worker a cessé de l'attendre. Il ne tournait qu'une fois le
  serveur arrêté.
- Un job d'un serveur planté n'attend plus 30 secondes de plus quand la réponse de Redis se perd.
- Un job planifié n'est plus perdu si la connexion à Redis se coupe pendant que le scheduler le déplace. Avant, il était retiré, puis republié.
- Un job n'est plus relancé parce que Redis était absent au moment de le confirmer : le worker répète la confirmation.
- Une erreur de Redis (`LOADING` après un redémarrage, `READONLY`, `OOM`, droit ACL manquant) n'arrête plus un worker ni le heartbeat.
- `systemctl stop`, Heroku et Ctrl-C envoient le signal d'arrêt à tous les processus à la fois : le sidecar s'arrêtait avant le serveur, et les
  jobs qui se terminaient ne pouvaient plus être confirmés. Ils étaient relancés ailleurs.
- **Un second signal pendant l'arrêt ne coupe plus les jobs en cours.** `foreman`, par exemple, en envoie deux pour un seul Ctrl-C : le serveur
  mourait aussitôt, et ses jobs attendaient d'être repris par un autre.
- Un membre planifié illisible, une file cassée ou une erreur de récupération n'arrêtent plus le scheduler.
- Un job dont le programme de publication a disparu en cours de route ne bloque plus sa file pendant 30 secondes.
- La récupération et la promotion rendent le job tel qu'il a été écrit : les grands entiers et les listes vides ne changent plus.
- `requeue` publie le job avant de le retirer : une coupure entre les deux n'en perd plus.
- Un programme qui ne fait que publier relance son sidecar mort. Avant, toutes ses publications échouaient jusqu'à son redémarrage.
- `retryDelay` qui renvoie `NaN` ou l'infini, ou une erreur dont le message est illisible, ne cassent plus le traitement de l'échec.
- Un worker qui plante pendant que les autres démarrent encore est relancé. Il ne l'était jamais, et son job attendait l'arrêt du serveur.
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
