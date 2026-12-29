# solid-jobs-node

[![Build Status](https://github.com/nicolasva/solid-jobs-node/actions/workflows/ci.yml/badge.svg)](https://github.com/nicolasva/solid-jobs-node/actions/workflows/ci.yml)
[![npm version](https://img.shields.io/npm/v/solid-jobs-node.svg)](https://www.npmjs.com/package/solid-jobs-node)
[![Downloads](https://img.shields.io/npm/dm/solid-jobs-node.svg)](https://www.npmjs.com/package/solid-jobs-node)
[![License: LGPL v3+](https://img.shields.io/npm/l/solid-jobs-node.svg)](LICENSE.txt)
[![Documentation](https://img.shields.io/badge/docs-README-blue.svg)](https://github.com/nicolasva/solid-jobs-node#readme)

Port Node.js de [solid-jobs](https://github.com/nicolasva/solid-jobs) (Ruby), comme
[solid-jobs-py](https://github.com/nicolasva/solid-jobs-py) (Python) : jobs fiables sur Redis ou sur SolidEngine, au choix,
exécutés dans des **`worker_threads`** (un isolat V8 par worker, la boucle d'événements principale n'est jamais bloquée).

**Redis n'est pas recodé en JavaScript.** Tout l'accès Redis passe par un processus compagnon Ruby
(*sidecar*) qui embarque la gemme [`solid-redis`](https://github.com/nicolasva/solid-redis). SolidEngine est appelé
directement, sans Ruby. Zéro dépendance npm.

```
[ Processus Node.js ]
   |-- Worker Thread 1 (isolat V8) --\
   |-- Worker Thread 2 (isolat V8) --+--> Socket Unix (0600) --> Sidecar Ruby (solid-redis) --> Redis
   |-- Worker Thread N (isolat V8) --/        JSON lines
   |
   \-- ou, sans Redis ni Ruby --------> Socket Unix ou TCP ---> SolidEngine
```

## Prérequis

- Node.js >= 20
- Pour Redis : un serveur Redis, Ruby et `gem install solid-redis` (**>= 2.0**) ; `bundle install` fonctionne aussi via le `Gemfile`
- Pour SolidEngine : un serveur SolidEngine. Ni Redis ni Ruby ne sont alors nécessaires, voir
  [Redis ou SolidEngine](#redis-ou-solidengine)

## Installation

```sh
npm install solid-jobs-node     # embarque lib/solid_redis_gateway.rb
```

## Utilisation

```js
// myapp/jobs.js  (chargé dans le processus principal ET dans chaque worker thread)
const { Task } = require('solid-jobs-node');

class RecalculateAccount extends Task {
  static channel = 'critical';
  static maxFailures = 10;

  async executeTask(accountId) {
    // logique métier intensive ou asynchrone
  }

  static async retryDelay(failureCount, error, envelope) {
    return 5.0; // secondes, 'drop', 'archive' ou null (backoff par défaut)
  }
}

module.exports = { RecalculateAccount };
```

```js
const { RecalculateAccount } = require('./myapp/jobs');

await RecalculateAccount.enqueue(42);
await RecalculateAccount.enqueueMany([[1], [2], [3]]);
await RecalculateAccount.enqueueAfter(30, 42);        // 30 secondes de délai
await RecalculateAccount.scheduleAt(dateOrTimestamp, 42);
await RecalculateAccount.withOptions({ channel: 'low' }).enqueue(42);
```

Les tâches sont retrouvées par `static taskName` (défaut : nom de la classe) parmi les exports des fichiers `--require`.
Les arguments doivent être JSON-natifs (`onComplexArguments` : `'raise'` par défaut, `'warn'` ou `'ignore'`). Un texte coupé au
milieu d'un emoji et des arguments imbriqués sur plus de 998 niveaux sont toujours refusés : aucun worker ne pourrait les relire.

Configuration programmatique :

```js
const { configure } = require('solid-jobs-node');
configure({ redisUrl: 'redis://127.0.0.1:6379/0', concurrency: 4, channels: ['critical,3', 'default'] });
```

Exécuter les workers :

```sh
REDIS_URL=redis://127.0.0.1:6379/0 solid-jobs-node -r ./myapp/jobs.js -c 4 --channel critical,3 --channel default -t 25
```

Options : `-r/--require` (répétable), `-C/--config` (JSON ou `.js`/`.cjs`), `-c/--concurrency`, `--channel nom[,poids]`,
`-t/--timeout`, `--redis-url`, `--backend`, `--engine-url`, `--gateway-processes`, `--prefetch`, `--warm-ipc`. Signaux :
`SIGTERM`/`SIGINT` arrêt gracieux (voir [Arrêt](#arrêt)), `SIGTSTP` pause des réservations (quiet), `SIGTTIN` statut.

Variables d'environnement : `REDIS_URL`, `SOLID_ENGINE_URL`, `SOLID_JOBS_RUBY` (commande ruby, ex. `bundle exec ruby`),
`SOLID_JOBS_GATEWAY_SOCKET` (utiliser un sidecar déjà lancé), `SOLID_JOBS_GATEWAY_PROCESSES`, `SOLID_JOBS_PREFETCH` (`1`/`true`), `SOLID_JOBS_LOG_LEVEL`.

Tests : `await Task.execute(...)` exécute en ligne ; `await Lab.capture(async () => { ... })` capture au lieu d'écrire
dans Redis (`Task.captured()`, `Task.executeNext()`).

## Redis ou SolidEngine

Vos tâches ne changent pas : c'est la configuration qui dit où les jobs sont rangés. Sans ces options, tout reste dans Redis.

```js
configure({ backend: 'solid_engine', url: 'unix:///var/run/solidengine.sock' });   // ou 'tcp://127.0.0.1:7777'
```

```sh
solid-jobs-node -r ./myapp/jobs.js --backend solid_engine --engine-url unix:///var/run/solidengine.sock
```

Avec SolidEngine seul, ni Redis ni Ruby ne sont nécessaires : aucun sidecar, aucun heartbeat, aucun scheduler ne démarre.

On peut aussi choisir **file par file**, pour faire tourner les deux côte à côte et migrer progressivement :

```js
configure((config) => {
  config.channels = ['critical', 'default', 'bulk'];
  config.backends = {
    engine: { adapter: 'solid_engine', url: 'unix:///var/run/solidengine.sock' },
  };
  config.channelBackends = { default: 'engine', bulk: 'engine' };    // 'critical' reste dans Redis
});
```

Le même serveur lance alors `concurrency` workers pour Redis et `concurrency` workers pour SolidEngine. Dans un fichier de
configuration JSON, les clés sont `backend`, `engine_url`, `backends` et `channel_backends`.

Options d'un backend SolidEngine : `url`, `leaseMs` (30 000 ms : durée pendant laquelle un job est réservé ; elle est prolongée tant
que le job tourne), `timeout` (5 000 ms par requête), `channelIds` (`{ bulk: 12 }`).

Un backend Redis peut aussi avoir sa propre `url`, pour publier vers un autre Redis. Un serveur ne lit que le sien, celui de
`redisUrl` : l'autre Redis a besoin de ses propres serveurs. Si l'un de ses `channels` est dans un autre Redis, le serveur ne démarre pas
et dit pourquoi (`ConfigurationError`), au lieu de laisser ces jobs attendre pour toujours. S'il n'arrive pas à comparer les deux
adresses, il l'écrit dans les logs et démarre.

| | Redis | SolidEngine |
|---|---|---|
| Au moins une fois, réservation, nouvelles tentatives, planification | oui | oui |
| Récupération après un crash | oui (10 à 25 s sur le même hôte, environ une minute sinon) | oui (fin de la réservation, 30 s par défaut) |
| Limite des crashs | `maxCrashes`, pour le seul job en cause | `max_failures + 1` essais, crashs et échecs ensemble |
| Pas de doublon pour un même identifiant de job | non | oui |
| `getJob`, `cancel` | non | oui |
| Archive des jobs abandonnés (`DiscardedTasks`), `IntegrityCheck`, compteurs | oui | non : le moteur garde lui-même ses jobs morts |
| Durabilité | réglage de Redis | réglage du serveur : `memory` (par défaut, tout est perdu à l'arrêt), `balanced` ou `strict` |

`backend.supports('get_job')` le dit au programme, et ce qu'un backend ne sait pas faire lève `NotSupported`.

À savoir avec SolidEngine :

- L'identifiant d'un job doit être un UUID (c'est le cas par défaut).
- Une file y est un numéro, calculé à partir de son nom (CRC32, comme en Ruby et en Python). Deux noms peuvent donner le même :
  en production, fixez-les avec `channelIds`.
- Le moteur ne modifie pas un job rangé : `retry_channel` et les champs d'erreur (`exception_message`…) n'y existent pas, et
  `retry_within` compte à partir de la création du job. `'drop'` et `'archive'` terminent tous deux le job.
- **Un crash coûte un essai à chaque job que le worker ou le serveur avait réservé.** Avec `maxFailures = 0`, le premier les termine tous.
  Voir [Quand un job arrête son serveur à chaque fois](#quand-un-job-arrête-son-serveur-à-chaque-fois).

**Changer le backend d'une file ne déplace pas ses jobs.** Laissez un worker vider l'ancienne file, puis changez les programmes qui
publient, puis les workers. Les jobs planifiés et en attente de nouvelle tentative restent dans Redis : quand l'un d'eux arrive à
échéance alors que sa file est partie ailleurs, le scheduler le garde (événement `job.promotion_blocked`, un avertissement par
minute). `HeldTasks` les liste, et `requeue()` les publie au nouvel endroit :

```js
const { HeldTasks } = require('solid-jobs-node');
for (const task of await new HeldTasks().tasks()) await task.requeue();
```

## Quand la réponse de Redis se perd

Depuis `solid-redis` 2.0, une écriture dont la réponse n'est jamais arrivée n'est plus renvoyée en cachette : Redis l'a
peut-être exécutée. `enqueue` lève alors `RedisConnectionError` avec `error.outcomeUnknown === true` : **le job est peut-être
enregistré**. Si vous le republiez, il peut tourner deux fois. Quand `outcomeUnknown` vaut `false`, le job n'a pas été enregistré.
(`enqueueMany` publie par lots : une erreur ne concerne que le lot en cours, les précédents sont enregistrés.)

```js
try {
  await RecalculateAccount.enqueue(42);
} catch (error) {
  if (error.outcomeUnknown) { /* peut-être enregistré : vérifier, ou republier si le job supporte de tourner deux fois */ }
}
```

`SolidEngineConnectionError` a le même champ. Avec SolidEngine, republier **avec le même identifiant** ne crée pas de doublon :
`withOptions({ id })`.

Pour vos propres écritures, `idempotentCall` dit qu'une commande peut tourner deux fois ; elle est alors renvoyée d'elle-même :

```js
const { config } = require('solid-jobs-node');
const redis = await config().connect();
await redis.idempotentCall('SET', 'cle', 'valeur');
```

Côté serveur, un job terminé n'est pas relancé parce que Redis était absent : son worker répète la confirmation jusqu'à ce que Redis
l'accepte, et ne prend pas d'autre job entre-temps.

## Concurrence

Le processus principal (Conductor, heartbeat, scheduler, récupération) pilote N `worker_threads`. Chaque thread a sa propre
connexion au sidecar (donc son propre `SolidRedis::Client`) et exécute une boucle claim → exécution → ack. Les workers ne
partagent aucune mémoire avec le thread principal (*shared-nothing*) ; heartbeat et statistiques remontent par `postMessage`.
Une tâche `async` n'occupe pas le worker pendant ses `await`, mais un job synchrone gourmand en CPU bloque son worker (pas les autres).

## Plusieurs sidecars (`--gateway-processes N`)

Un sidecar Ruby est limité par son GVL : sur des jobs très courts il sature un cœur (~6 000 jobs/s mesurés). Avec
`--gateway-processes N` (ou `SOLID_JOBS_GATEWAY_PROCESSES`, ou `config.gatewayProcesses`), N sidecars indépendants
démarrent chacun sur sa propre socket 0600 et le worker `i` utilise le sidecar `i % N` : la charge est répartie de façon
déterministe, sans changer le protocole ni le fencing. Défaut : `min(concurrence, 4)` (1 avec `--warm-ipc`). Coût : environ +30 à 40 MiB de RAM par sidecar. Sans
effet avec `--warm-ipc` (une seule connexion). Utile surtout pour des jobs courts ; pour des jobs CPU le gain est faible.

Les sidecars sont supervisés : le thread principal vérifie chaque seconde qu'ils tournent et relance un sidecar mort **sur la
même socket**. Les workers qui y étaient connectés se reconnectent seuls et reprennent leur claim (testé : un sidecar tué
en cours de run, 300 jobs sur 300 terminés). Un programme qui ne fait que publier relance aussi le sien, à la publication suivante.

## Prefetch (`--prefetch`)

Désactivé par défaut. Avec `--prefetch` (ou `SOLID_JOBS_PREFETCH=1`, ou `config.prefetch`), chaque worker dispose de deux
slots de réservation indépendants : pendant que le job du slot A s'exécute, la réservation du slot B est déjà en vol. Chaque
slot a sa propre liste `claimed`, son propre claim et son propre fencing token ; les scripts Lua et la récupération après
crash sont inchangés. Au plus **un** job supplémentaire est détenu par worker, et seulement avec la réservation fiable.
Un job préchargé reste donc visible et récupérable par la reprise après crash, et ce crash ne compte pas contre lui
([détails](#quand-un-job-arrête-son-serveur-à-chaque-fois)). Un job synchrone bloquant le thread, la
réservation anticipée est écrite avant le démarrage du job (un tour de boucle d'événements) : sans cela, elle n'était
envoyée qu'à la fin du job et le prefetch restait sans effet sur les jobs CPU (25 % de jobs déjà réservés au lieu de ~100 %).

## Sondage des files vides

Quand aucune file n'a de job, un worker réessaie après 5 ms, puis double le délai (avec ±25 % de jitter) jusqu'à 250 ms ;
il revient à 5 ms dès qu'un job est trouvé. Après une longue inactivité, un premier job peut donc attendre jusqu'à 250 ms.
Au repos, 8 workers génèrent ~70 commandes Redis/s.

## Warm IPC (connexion unique multiplexée)

Option `--warm-ipc` (ou `configure({ warmIpc: true })`, ou `"warmIpc": true` dans le fichier de config) : le thread principal
ouvre **une seule connexion persistante** vers le sidecar et multiplexe dessus tout le trafic Redis des worker threads
(workers, heartbeat, scheduler). Les workers envoient leurs requêtes par `postMessage` (clonage structuré V8) avec un
identifiant de requête ; les réponses sont routées par cet identifiant, avec timeout de 30 s. Si la socket tombe, les
requêtes en attente sont rejetées et la connexion se rétablit à l'appel suivant.

```
Sidecar Ruby (solid-redis) <== socket 0600, JSON/ligne ==> Thread principal (multiplexeur)
                                                              |-- postMessage --> Worker 1
                                                              |-- postMessage --> Worker 2
```

Différences avec la spec proposée : le sidecar parle le protocole commande Redis (`command`/`pipeline`), pas des actions
métier `reserve`; la réservation reste donc atomique côté Redis (script Lua) et faite par chaque worker, avec ack
fenced. Le moteur de réservation n'est pas dupliqué dans le thread principal, ce qui conserve les garanties at-least-once.
Contrepartie : tout le trafic est sérialisé sur une seule connexion Redis (moins de connexions, un peu plus de latence en charge).

## Garanties (identiques aux versions Ruby et Python)

Mêmes clés Redis (`solid_jobs:*`) et mêmes scripts Lua que la version 0.12.0 de Ruby, à l'octet près : réservation atomique avec jeton de claim
(*fencing token*) dans une liste *claimed* par worker, ack/requeue protégés par ce jeton, ack différé fusionné avec la
réservation suivante, récupération des jobs d'un serveur disparu (voir plus bas), retries avec backoff,
archive des échecs, tâches planifiées, barrière de publication, `IntegrityCheck`.
Livraison **at-least-once**, jamais exactly-once : rendez vos jobs idempotents.

**Jobs planifiés** : le scheduler lit les jobs arrivés à échéance sans les retirer, puis les déplace un par un, chacun par un script
atomique. Une réponse perdue ou un serveur tué à ce moment n'en perd aucun.

**Quarantaine** : ce qui n'est pas un job (JSON coupé, `id` absent…) est mis de côté, octet pour octet, et n'empêche pas les autres
d'avancer. Cela vaut pour un job planifié, une entrée d'une file et une entrée de la liste d'un serveur disparu (`entry.source`) :

```js
const { QuarantinedTasks } = require('solid-jobs-node');
for (const entry of await new QuarantinedTasks().tasks()) console.log(entry.reason, entry.raw);   // puis requeue(envelope) ou delete()
```

Les intercepteurs de publication s'exécutent quand le job est publié, pas une seconde fois quand il arrive à échéance.

**Résilience aux crashs (chaos proof)** : si un thread worker meurt (exception non interceptée, `process.exit` dans une
tâche), le Conductor rend son job à sa file et le remplace. Voir
[Quand une partie du serveur s'arrête seule](#quand-une-partie-du-serveur-sarrête-seule). Si tout le processus meurt, un autre serveur reprend
ses jobs : voir « Quand un serveur disparaît ». Un job qui recommence à chaque fois finit parmi les jobs abandonnés : voir
[Quand un job arrête son serveur à chaque fois](#quand-un-job-arrête-son-serveur-à-chaque-fois).

**Options illisibles** : un job dont un autre programme a mal écrit `max_failures` ou `retry_within` n'est pas repris quand il échoue. Il part
dans les échecs, avec un avertissement.

## Quand un serveur disparaît

Chaque serveur écrit un signe de vie (*heartbeat*) toutes les 5 secondes, et Redis l'oublie après 60. Le scheduler de chaque serveur
regarde depuis combien de temps les autres se taisent. Il rend les jobs d'un serveur à leurs files quand :

- ce serveur se tait depuis 60 secondes ;
- ou depuis 15 secondes, soit trois signes de vie, et son processus n'est plus sur cet hôte.

Après un crash, les jobs reviennent donc en 10 à 25 secondes si un autre serveur tourne sur le même hôte, et en une minute environ sinon.
Un arrêt normal n'attend pas : le serveur rend lui-même ses jobs.

- **Seul Redis mesure le silence.** Les horloges des hôtes ne comptent pas.
- **Un serveur vérifie d'abord que les signes de vie arrivent.** Il ne juge les autres qu'une fois que les siens atteignent Redis depuis
  15 secondes. Et quand un signe de vie s'efface d'un coup, il lui laisse 15 secondes pour revenir : après une panne de Redis, ou son
  redémarrage sur une ancienne sauvegarde, tous les serveurs ont l'air morts pendant un instant.
- **Un serveur qui démarre** ne reprend que les jobs des serveurs disparus de son propre hôte. Son scheduler s'occupe des autres : si leur
  hôte a disparu depuis longtemps, leurs jobs reviennent 30 à 45 secondes après le démarrage.
- **Un job que Redis refuse de déplacer reste où il est**, par exemple quand la clé de sa file n'est pas une liste. Une erreur l'écrit dans
  les logs, au plus une fois par minute, et les autres jobs reviennent.

Le silence n'est pas une preuve. Un serveur encore vivant est pris pour mort, et ses jobs en cours tournent une seconde fois, quand :

- lui seul n'atteint plus Redis pendant plus de 60 secondes ;
- sa machine est suspendue plus de 60 secondes, puis repart ;
- il se tait plus de 15 secondes et partage son nom d'hôte avec un autre conteneur, qui ne voit pas son processus. Donnez à chaque
  conteneur son propre nom d'hôte : Docker et Kubernetes le font par défaut.

Aucun délai ne peut exclure ce second passage : rendez vos jobs idempotents.

## Arrêt

À `SIGTERM` ou `SIGINT`, tous les workers sont prévenus en même temps et partagent le même délai : `timeout` (25 s par défaut), puis
5 s. Les jobs en cours se terminent ; un job plus long est coupé (`worker.terminate()`) et rendu à sa file. Le heartbeat s'arrête
en dernier : sans lui, un autre serveur reprendrait des jobs qui tournent encore ici.

Pendant l'arrêt, un autre signal est ignoré : `foreman`, par exemple, en envoie deux pour un seul Ctrl-C. Pour attendre moins longtemps,
réduisez `--timeout`.

Un worker bloqué dans du code natif ne peut pas être coupé. Le serveur le signale, ses jobs seront repris par un autre serveur,
et le processus se termine de force (`SIGKILL`, donc statut 137) : `process.exit` attendrait ce worker, peut-être pour toujours.
Dans votre propre programme, `await server.stop()` renvoie l'état de chaque worker (`stopped`, `crashed`, `terminated` ou
`abandoned`), et `server.abandoned` liste ce qui n'a pas pu être arrêté.

Le sidecar ignore les signaux d'arrêt et se termine avec le serveur : systemd, Heroku et Ctrl-C envoient le signal à tous les processus à
la fois, et les derniers jobs n'auraient plus pu être confirmés.

## Quand une partie du serveur s'arrête seule

Un serveur a des workers, un scheduler et un heartbeat. Chacun travaille jusqu'à l'arrêt du serveur. S'il s'arrête avant, à cause d'un
défaut ou d'un job qui appelle `process.exit`, le serveur le remplace et continue :

- Une erreur `has ended by itself` donne dans les logs le nom de cette partie, la raison et le job en cours. L'événement `worker.degraded`
  part aussi vers `config.instrumenter` (`component`, `error_class`, `error_message` et les identifiants du job).
- Un nouveau worker, ou un nouveau scheduler, prend sa place après 100 ms. S'il n'arrive pas à démarrer, ou si le scheduler s'arrête encore,
  la pause passe à 500 ms, puis 2 et 5 secondes.
- Le job en cours retourne dans sa file, puis le nouveau worker démarre. Si Redis ne répond pas à ce moment, ce worker l'attend. Avec
  SolidEngine, le job revient à la fin de sa réservation.

Pendant ce temps, `server.running()` reste vrai. `server.stats().restarts` compte les remplacements.

## Quand un job arrête son serveur à chaque fois

Un job arrête son worker quand il appelle `process.exit`, mais aussi quand une erreur est levée dans un `setTimeout`, ou quand personne
n'attend une promesse rejetée, par exemple parce qu'un `await` manque. S'il fait planter Node.js ou prend la mémoire de toute la machine, il
arrête le serveur entier. Le job revient, et recommence.

Jusqu'à la 0.4.0, rien ne limitait cela dans Redis, et un long job qui tournait à côté pouvait ne jamais se terminer. Depuis la 0.5.0, un job
revient `maxCrashes` fois, 3 par défaut. Au crash suivant, il part dans les jobs abandonnés :

```js
const { configure, DiscardedTasks } = require('solid-jobs-node');
configure({ maxCrashes: 3 });       // null : il revient à chaque fois, comme jusqu'à la 0.4.0

for (const task of await new DiscardedTasks().locate('7ec33ed5-1b77-4bde-8960-bd77231f10ef')) {
  console.log(task.envelope.exception_message);   // « its server has ended 4 times while it was running »
  await task.requeue();                           // ses crashs sont oubliés
}
```

Ce réglage se fait dans le programme, par exemple dans un fichier chargé avec `--require`.

**Un crash, c'est la fin d'un serveur, ou d'un de ses workers, pendant qu'il exécutait ce job.** Celui qui reprend le job compte ce crash, dans
le script qui déplace le job :

- Les crashs d'un job sont dans `solid_jobs:crashes:<id>`, un champ par réservation. Une réponse perdue, ou deux serveurs qui reprennent le
  même job, ne comptent qu'un crash. Redémarrer tous les serveurs n'y change rien.
- Redis les oublie 72 heures après le dernier, et quand le job est abandonné.
- La limite est celle du serveur qui exécutait le job.

**Un job n'est abandonné que s'il tournait seul à son dernier crash.** Quand tout le serveur s'arrête, Redis ne sait pas lequel de ses jobs en
est la cause. Un job qui a atteint la limite, et qui avait des voisins lors d'un de ces crashs, tourne donc seul la fois suivante :

- Le serveur qui le trouve ne prend pas d'autre job, laisse 60 secondes aux siens pour finir, puis l'exécute. Les logs disent
  `lets job … run alone`.
- S'il se termine bien, c'est tout. Si son serveur s'arrête, il est abandonné.
- Après 60 secondes, les autres workers reprennent. Si le serveur s'arrête plus tard, avec d'autres jobs, rien n'est décidé, et le job sera
  seul deux fois plus longtemps la fois suivante, 68 heures au plus.
- Deux jobs de ce genre ne tournent jamais ensemble sur un serveur : le second passe derrière les autres de sa file. Les autres serveurs
  continuent comme d'habitude.

Les voisins du job en cause ne sont donc pas abandonnés avec lui. Ils tournent seuls une fois, et se terminent. Quand seul un worker
s'arrête, le serveur sait quel job en est la cause : lui seul compte, et personne n'attend.

**Ce qui ne compte pas**

| Ce qui s'est passé | Ce que devient le job |
|---|---|
| Le serveur devait s'arrêter, puis son processus a été tué avant la fin du job | Il revient. Le serveur avait marqué ses réservations (`stopping`) |
| Un démarrage a échoué alors que le job avait commencé | Il revient |
| Le job était seulement réservé, derrière un autre (`--prefetch`) | Il revient |
| Le serveur était coupé de Redis ou suspendu, et continue | Le crash compte quand un autre serveur reprend le job. Le premier le retire quand il finit le sien |
| Un programme prend lui-même des jobs, avec `backend.claim` | Ils reviennent. Un tel programme n'a pas de signe de vie, et semble mort pendant qu'il travaille |

**Ce que Redis ne distingue pas d'un crash du job.** Tout cela compte pour les jobs en cours. Un job dont c'est le dernier crash, et qui était
seul, est abandonné à tort. Ses données sont gardées : republiez-le.

| Ce qui s'est passé | Remarque |
|---|---|
| La machine est perdue, quelqu'un envoie `SIGKILL`, ou le système arrête le serveur parce qu'un autre processus prend la mémoire | Pour un long job, il en faut quatre, à moins de 72 heures les uns des autres |
| Un serveur s'arrête sans cesse pour une raison à lui, par exemple une version défectueuse | Réparez-le, puis republiez les jobs. `maxCrashes: null` l'évite, mais alors rien n'est compté |
| Un job précédent a laissé un `setTimeout`, une promesse ou de la mémoire, et c'est cela qui arrête le worker | Le job en cours paie pour lui |
| Le job venait de finir : sa confirmation part avec la réservation suivante | Il compte comme en cours, et tourne une seconde fois |
| Avec `--prefetch`, un job arrête son serveur à son premier essai, juste après la fin d'un autre | Ce crash peut compter pour l'autre. Dès le deuxième essai, il compte pour le bon |
| Le serveur devait s'arrêter alors que Redis ne répondait pas | Il ne peut pas marquer ses réservations. Les logs disent `could not tell Redis that this server stops` |
| Le serveur a pris le job au moment même de l'arrêt | La marque peut arriver trop tôt |
| Le serveur est coupé de Redis plus de 60 secondes, alors qu'il exécute seul un job qui a déjà atteint la limite | Le job est abandonné alors qu'il continue. Sa confirmation est ensuite refusée, et les logs le disent |
| Redis redémarre sur une ancienne copie | Les crashs depuis cette copie sont oubliés, comme tout le reste |

**Ce qui est gardé.** Le job est dans `DiscardedTasks` tel qu'il a été publié, avec `exception_type` (`SolidJobs::TooManyCrashes`),
`exception_message` et `crash_count`. `requeue()` le republie, et son compte repart de zéro. Une erreur dans les logs donne son identifiant.
`afterFinalFailure` n'est pas appelé : le code de l'application est peut-être ce qui arrête les serveurs.

**Les événements.** `job.crashed` arrive à chaque crash, avec `crashes`, `max_crashes`, `jobs_in_progress` (combien de jobs ont pu en être la
cause) et `abandoned`. `node_id` est le serveur qui s'est arrêté, `reservation_id` et `attempt` sont ceux de la réservation. Puis vient
`job.recovered`, ou `job.dead` avec `error_class` et `error_message`.

**Avec SolidEngine**, c'est le moteur qui compte, et autrement. Chaque réservation est un essai, qu'elle finisse par un échec ou par un crash,
et un job est mort après `max_failures + 1` essais, 26 par défaut. Le moteur ne sait pas quel job est en cause : un crash coûte un essai à tous
les jobs que le serveur avait réservés. Il n'émet pas `job.dead` dans ces cas. Sur un serveur qui exécute aussi des jobs de SolidEngine, l'un
d'eux est peut-être en cause : un job de Redis n'y est abandonné qu'après sept crashs de plus.

**Plusieurs versions en même temps.** Elles se comprennent, aussi d'un langage à l'autre. Un serveur plus ancien ne compte rien et ne laisse
aucun job tourner seul : la limite n'a tout son effet qu'une fois tous les serveurs à jour. Et quand un ancien serveur reprend une partie des
jobs d'un nouveau qui a planté, les autres ont l'air d'avoir tourné seuls.

**Droits Redis.** Si l'utilisateur Redis du serveur est limité (ACL), permettez-lui les clés `solid_jobs:crashes:*`. Sans elles, les jobs
reviennent sans limite, et les logs le disent. Si ses commandes sont permises une à une, il lui faut aussi `HGETALL`, `HLEN`, `HVALS`,
`HEXISTS` et `PEXPIRE` : sans elles, les jobs d'un serveur qui a planté ne reviennent pas.

## Protocole du sidecar

Une requête JSON par ligne, une réponse par ligne :

```
{"command": "RPOP", "args": ["queue"]}      -> {"status": "OK", "data": ...}
{"pipeline": [["SET","a",1],["INCR","a"]]}  -> {"status": "OK", "data": [...]}
erreur                                      -> {"status": "ERROR", "error": {"class": "...", "message": "...", "outcome_unknown": true}}
```

- `"idempotent": true` : la commande peut tourner deux fois, elle est renvoyée si sa réponse se perd. Dans un pipeline, une telle commande
  s'écrit `{"command": "SET", "args": ["a", 1], "idempotent": true}`.
- `"outcome_unknown": true` : Redis a peut-être exécuté la commande.
- Des octets qui ne sont pas de l'UTF-8 s'écrivent `{"base64": "..."}` ; avec `"exact": true`, ils reviennent sous cette forme.
- Une ligne fait au plus 64 Mio ; au-delà, le sidecar répond par une erreur et ferme la connexion.

Socket `0600` dans un répertoire temporaire `0700` ; le sidecar s'arrête quand le parent meurt (EOF sur stdin). Le client et
le sidecar vont ensemble : un sidecar lancé à part (`SOLID_JOBS_GATEWAY_SOCKET`) doit avoir la même version.

## Benchmark : BullMQ vs solid-jobs-node

Mesures sur une machine (macOS Apple Silicon, 12 CPU logiques, Node v26.7.0, Redis 8, BullMQ 6.3.15). **Tableau 1 (avant
correction du prefetch sur jobs synchrones)**, médianes de
5 répétitions de 20 000 jobs sur une file préremplie. Job CPU : boucle entière de 100 000 itérations. Les sidecars Ruby
sont inclus dans la RAM et le CPU de solid-jobs-node. `xN` = N sidecars, `pf` = `--prefetch`. Harnais : dépôt
`benchmark-solid-jobs-node-vs-bullmq`.

| Charge | c | BullMQ (jobs/s) | solid-jobs-node x4+pf | x8+pf | RAM BullMQ | RAM x4+pf / x8+pf |
|---|---:|---:|---:|---:|---:|---:|
| noop | 8 | 18 352 | 18 033 (0,98×) | **19 577 (1,07×)** | 886 MiB | 329 / 448 MiB |
| noop | 4 | 15 312 | 14 444 (0,94×) | 14 382 (0,94×) | 544 MiB | 258 / 367 MiB |
| cpu | 8 | 15 348 | 12 516 (0,82×) | 13 613 (0,89×) | 877 MiB | 336 / 455 MiB |
| cpu | 4 | 11 935 | 9 902 (0,83×) | 9 793 (0,82×) | 501 MiB | 263 / 368 MiB |

À retenir :

- **Devant** sur les jobs courts à concurrence 8 avec x8+pf (1,07×, sur 5 répétitions sur 5), avec environ 49 % de RAM en moins ;
  avec x4+pf, 0,98× avec environ 63 % de RAM en moins.
- **Derrière** sur les jobs CPU (0,82–0,89×) et à concurrence 4 (0,82–0,94×). Le coût CPU par job est plus élevé
  (cpu c=8 : ~0,47 CPU-s pour 1 000 jobs contre ~0,30), dont environ 135 µs par job pour les sidecars Ruby.
- Les chiffres de BullMQ varient d'une session à l'autre (jobs CPU c=8 : 14 255 puis 15 348) : ne comparer qu'au sein d'une même session.
- Les modèles diffèrent : BullMQ utilise N processus, solid-jobs-node N `worker_threads` + sidecars. BullMQ en `worker_threads` n'a pas été comparé.
- Les latences file → démarrage d'une file préremplie ne sont pas représentatives ; voir ci-dessous.

**Tableau 2 : campagne complète après correction du prefetch** (réservation anticipée écrite avant le job). 5 passes
alternées (BullMQ, x4+pf, x8+pf dans chaque passe), 20 000 jobs par exécution, 0 erreur sur les 90 exécutions, session distincte du tableau 1
(BullMQ varie d'une session à l'autre : ne comparer que dans un même tableau). Débit en médiane (min–max), ratio = médiane des ratios
appariés à BullMQ de la même passe, RAM = pic de l'arbre de processus :

| Charge | c | BullMQ | solid x4+pf | ratio | RAM | solid x8+pf | ratio | RAM |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| noop | 4 | 15 408 (14 850–16 035) | 14 715 (14 380–15 056) | 0,94× | 257 vs 546 MiB | 14 919 (14 549–15 326) | 0,96× | 366 MiB |
| noop | 8 | 18 335 (16 375–18 501) | 17 071 (16 240–17 457) | 0,93× | 330 vs 887 MiB | 18 872 (17 753–19 812) | **1,04×** | 445 MiB |
| noop | 12 | 18 911 (18 281–20 094) | 15 706 (14 579–16 309) | 0,81× | 400 vs 1 277 MiB | 19 622 (17 628–19 905) | 1,00× | 509 MiB |
| cpu | 4 | 11 960 (11 283–12 123) | 11 630 (11 576–12 117) | 0,99× | 260 vs 503 MiB | 11 887 (11 482–12 153) | 1,00× | 371 MiB |
| cpu | 8 | 15 559 (14 455–15 826) | 13 163 (12 319–13 393) | 0,84× | 340 vs 877 MiB | 14 393 (13 747–14 901) | 0,94× | 455 MiB |
| cpu | 12 | 16 593 (13 370–16 929) | 12 143 (11 632–12 893) | 0,77× | 414 vs 1 270 MiB | 13 616 (12 427–13 847) | 0,82× | 530 MiB |

À retenir de cette campagne (une machine, un benchmark) :

- **Parité** à c=4 sur jobs CPU (0,99× à 1,00×) et pour x8+pf à noop c=12 (1,00×) ; **légèrement devant** en noop c=8 avec x8+pf
  (1,04×, mais plage 17 753–19 812 qui recoupe BullMQ).
- **Derrière** sur jobs CPU à c=8 (0,84× avec 4 sidecars, 0,94× avec 8) et c=12 (0,77–0,82×), et en noop à c=4 (0,94–0,96×).
- Avec peu de sidecars, la concurrence élevée est limitée : x4+pf recule à c=12 (0,77–0,81×) ; viser un sidecar par worker, jusqu'à 8.
- **RAM** : moins que BullMQ dans toutes les configurations : −48 % à −69 % avec x4, −26 % à −60 % avec x8 (selon charge et concurrence).
- Le correctif du prefetch a surtout joué sur les jobs CPU à c=4 (0,84× avant, ~1,00× maintenant) ; à c=8 le gain est plus modeste et la
  limite restante n'est pas identifiée. Cycle mesuré fin du job N → début du job N+1 (cpu c=4, prefetch) : ~90 µs avant
  (25 % de successeurs déjà réservés), ~25 µs après (100 %).

**Latence file → démarrage** (arrivées à cadence fixe, 8 workers, jobs CPU de ~0,5 ms, une exécution par point, 20 % de
lignes de démarrage exclues). Le sondage adaptatif a fait passer p50 de ~125 ms (sommeil fixe de 250 ms) à quelques ms :

| Cadence | p50 | p95 | p99 |
|---|---:|---:|---:|
| 1 000 jobs/s | 3 ms | 5 ms | 7 ms |
| 3 000 jobs/s | 3,3 ms | 5,7 ms | 6,7 ms |
| 6 000 jobs/s | 5,3 ms | 9–13 ms | 15–24 ms |

À partir de ~8 000 jobs/s la capacité de ce scénario est dépassée (la file s'allonge). BullMQ n'a pas été mesuré sur cette latence ;
l'attente jusqu'à 250 ms après une longue inactivité subsiste. Le prefetch n'a pas montré d'effet sur la latence à ces charges.

## Écarts par rapport à la spec

- Le sidecar Ruby est démarré une fois par processus et partagé par tous les threads (une connexion par thread).
- Fichier de configuration : JSON ou module JS (pas de TOML dans Node).
- `HeldTasks`, `QuarantinedTasks`, `Counters` et `IntegrityCheck` ne lisent que Redis.
- Pas de Warm IPC Pool (spécifique à Python) ni d'adaptateur Rails.

## Développement

```sh
bundle install
redis-server --port 6390 --save "" --appendonly no --daemonize yes
REDIS_URL=redis://127.0.0.1:6390/15 npm test
SOLID_ENGINE_BIN=/chemin/vers/solid-engine-server REDIS_URL=redis://127.0.0.1:6390/15 npm test
```

Les tests utilisent `FLUSHDB` sur la base indiquée : n'utilisez pas une base de production. Sans `SOLID_ENGINE_BIN`, les tests qui ont
besoin d'un vrai serveur SolidEngine sont sautés.

GitHub lance toute la suite à chaque changement, sous Linux et macOS, avec Node 20 à 26, Ruby 3.2 à 4.0 et SolidEngine 1.3.0, puis
les tests SolidEngine avec sa version 1.2.1. Un test sauté y compte comme un échec, et une version n'est publiée que si tout est vert.

## Licence

LGPL-3.0-or-later — voir [LICENSE.txt](LICENSE.txt).
