# Laborator 3 PAD — proxy și transparență în distribuire

## Pornire Docker

```sh
./scripts/start.sh
# opțional, doar dacă sunt necesare produsele exemplu:
docker compose --profile initialization run --rm seed
```

Configurația principală include toate componentele. Fișierul `docker-compose.sharding.yml` rămâne un overlay de compatibilitate, nu un al doilea deployment independent. `bootstrap` inițializează sau extinde replica set-urile fără să elimine membri/date, creează colecțiile și indexurile și verifică egalitatea bazelor. Nu alege automat o bază „corectă” atunci când există divergențe. Prima pornire poate dura câteva minute.

**Migrare din versiunea veche:** config serverele foloseau volume anonime în `/data/configdb`. Nu recrea acele containere cu noua configurație înainte de migrarea offline, pe rând, a volumelor. Instalația auditată a fost migrată cu păstrarea volumelor originale. `docker-compose.before-sharding.yml` este doar istoric; nu îl combina cu noua configurație. Nu folosi `down -v` pentru actualizare.

## Acces

- Gateway Docker: http://localhost:8000
- Gateway Docker de rezervă: http://localhost:8004
- Explorare date: http://localhost:8000/ui
- Documentație: http://localhost:8000/docs
- Dashboard Traefik local: http://localhost:8080/dashboard/
- API-uri pentru diagnostic: `127.0.0.1:8001`, `8002`, `8003`
- MongoDB Compass: `mongodb://localhost:27020,localhost:27021/` (routerele clusterului activ)
- Redis: `127.0.0.1:6379`

Porturile Docker sunt legate la loopback pentru laborator. Autentificarea/TLS pentru publicarea pe Internet necesită administrarea certificatelor și a secretelor; nu expune aceste servicii direct pe o rețea publică. Cele două gateway-uri Docker au porturi separate; nu reprezintă un VIP cu failover automat. Kubernetes oferă un Service stabil peste două replici gateway.

## API și concurență

`GET /products?offset=0&limit=100`, `GET /products/{id}`, `POST /products`, `PUT /products/{id}`, `DELETE /products/{id}`.

`Content-Type` selectează corpul JSON/XML. `Accept` selectează răspunsul, inclusiv erorile, și respectă ponderile `q`. XML respinge DTD/entități indiferent de codificare. Limita corpului: 16 KiB. Cantitatea trebuie să fie întreg JSON, nu boolean/șir. Pentru XML este convertit explicit textul numeric. Câmpurile necunoscute și duplicate sunt respinse.

POST acceptă `Idempotency-Key` (1–200 caractere). Repetarea aceleiași chei și aceluiași corp returnează același rezultat; un corp diferit dă 409. Cheile sunt păstrate pentru stabilitatea acestui contract. Refolosirea unei chei după ștergerea produsului reia răspunsul original, nu recreează produsul.

GET individual returnează `ETag`. **PUT și DELETE necesită `If-Match`** cu acel ETag: lipsa produce 428, o versiune veche produce 412. Acesta este un contract mai strict față de versiunea inițială. POST returnează și `Location`.

`X-Priority: high|normal` controlează două cozi de execuție per instanță. Patru workers rulează operațiile DB în thread-uri, fără blocarea event loop-ului. După cel mult trei selecții high este servită o cerere normal dacă așteaptă. Coada este limitată; supraîncărcarea produce 503. Nu există preempțiune a unei operații deja pornite și nici scheduler global între API-uri. `/scheduler` expune statisticile locale.

## Consistență și cache

Cele trei baze sunt logice în același cluster. Fiecare scriere actualizează toate trei, generația cache și evenimentul istoric într-o tranzacție `snapshot`/`majority`. PUT/DELETE verifică și egalitatea documentelor, nu doar existența lor. Istoricul este în `pad_control.events`.

GET listă citește generația autoritativă și pagina în aceeași tranzacție snapshot. Cheia Redis conține baza, generația, offset și limit. Un cache vechi nu mai este selectat după o scriere, chiar dacă Redis a fost indisponibil la acea scriere. Nu este necesară ștergerea cheilor vechi: expiră după 60 s. Cache HIT evită citirea paginii, dar păstrează o citire mică MongoDB pentru generație — compromis deliberat pentru consistență. Cheia globală de generație serializează scrierile și este un posibil prag de scalare.

`X-Cache: HIT|MISS|BYPASS`, `X-Cache-Key` și `X-Cache-Generation` fac mecanismul vizibil. Un cache per bază evită mascarea divergențelor. Redis are limită de memorie și fallback către MongoDB. `/health` verifică accesul efectiv la date și starea bootstrap; `/live` nu depinde de bază.

## MongoDB

- `rs0`: `mongo1`, `mongo2`, `mongo3`, infrastructura separată istorică;
- `cfgRS`: `cfg1`, `cfg2`, `cfg3`, volume denumite pe `/data/configdb`;
- `rs1`: `shard2`, `shard2b`, `shard2c`;
- `rs2`: `shard3`, `shard3b`, `shard3c`;
- `mongos` și `mongos2`: routere alternative;
- cheia pentru fiecare `food_dbN.products`: `{_id: "hashed"}`.

O majoritate de două din trei permite alegerea unui PRIMARY pe fiecare shard. Replicarea fizică și sincronizarea celor trei baze logice sunt mecanisme diferite. `rs0` nu este backup în timp real al clusterului sharded. Toate containerele rulează pe același calculator: pierderea calculatorului nu este tolerată prin această topologie locală.

## Kubernetes

Manifestul include namespace, ConfigMaps, trei Deployment-uri API, Services individuale și comun, două replici Traefik, Ingress, RBAC și PodDisruptionBudgets. Bazele și Redis sunt serviciile Docker externe, nu StatefulSets administrate de Kubernetes.

```sh
./scripts/deploy-k8s.sh
kubectl get deploy,pods,svc,ingress -n pad-food
kubectl port-forward -n pad-food service/gateway 8006:8000
```

Acces: http://localhost:8006/ui. Service NodePort: 30080, în funcție de accesibilitatea nodului Docker Desktop. `port-forward` trebuie păstrat deschis și nu demonstrează HA de transport; Ingress/Service continuă să gestioneze replicile în cluster. Imaginile locale trebuie încărcate în runtime-ul nodului, nu doar etichetate în Docker host. Scriptul documentează și tratează configurația locală Docker Desktop.

## Verificare

```sh
docker run --rm --network none --entrypoint python pad-food-api:3.0.2 -m unittest discover -s tests -v
python3 scripts/verify_http.py
docker compose --profile verification run --rm sync_service
```

`verify_http.py` creează produse cu identificatori proprii, le șterge și păstrează evenimentele de audit. Nu șterge produsele utilizatorului. Colecția Postman din `postman/` folosește doar gateway-ul și include un ciclu CRUD cu JSON/XML, idempotency și ETag. Testele de avarie sunt în `docs/DEMONSTRATIE.md`.

## Analiză și Data Warehouse

`/analytics/summary` agregă stocul pe categorii. `/analytics/history` arată faptele istorice POST/PUT/DELETE cu before/after. `scripts/warehouse.py` produce snapshot-uri istorice idempotente în `pad_control.snapshots`; nu modifică produsele. Acesta este un data mart educațional de inventar, nu o platformă enterprise de integrare multi-sursă. Istoricul începe din momentul migrării; trecutul nu este inventat.
