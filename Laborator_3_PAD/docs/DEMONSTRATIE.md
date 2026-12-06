# Susținerea laboratorului

## Verificări obișnuite

1. `docker compose ps -a`: API-uri healthy; bootstrap terminat cu exit 0.
2. `curl http://localhost:8000/health`: acces real la date.
3. Repetă `/health` și urmărește `database`; dashboard-ul arată trei servere UP și `wrr`.
4. Deschide `/ui`, apoi importă `postman/PAD_Laborator3.postman_collection.json`.
5. Rulează colecția pe gateway. PUT/DELETE folosesc obligatoriu `If-Match` obținut prin GET. Pentru Kubernetes schimbă numai `base_url` în `http://localhost:8006`.
6. `docker compose --profile verification run --rm sync_service`: compară toate documentele într-un snapshot, fără reparare automată.
7. Verifică shard key/chunk-uri și statusul replica set-urilor prin MongoDB Compass sau comenzile de citire din audit. `rs0` este separat de datele active.
8. `docker exec laborator_3_pad-api1-1 python -m scripts.warehouse`: snapshot idempotent pentru generația curentă; `/analytics/snapshots` îl expune.
9. `kubectl get deploy,pods,svc,ingress,cronjob,pdb -n pad-food`: trei API-uri, două gateway-uri, acces Service/Ingress și snapshot orar.

## Cache

Pentru o demonstrație deterministă pe aceeași bază folosește temporar portul de diagnostic 8001 sau urmărește antetul X-Database prin gateway:

```sh
curl -i 'http://localhost:8001/products?offset=0&limit=7'
curl -i 'http://localhost:8001/products?offset=0&limit=7'
docker exec laborator_3_pad-redis-1 redis-cli --scan --pattern 'pad:products:*'
```

Citește cheia exactă din `X-Cache-Key`, apoi GET/TTL în Redis. Un HIT nu reînnoiește TTL. După expirare, următoarea cerere este MISS. După o scriere, generația crește în MongoDB și se selectează altă cheie chiar dacă Redis a fost indisponibil. Nu este necesar `FLUSHDB`.

## Verificări funcționale care scriu numai date demonstrative

```sh
python3 scripts/verify_http.py
BASE_URL=http://localhost:8006 python3 scripts/verify_http.py
docker exec laborator_3_pad-api1-1 python -m scripts.verify_transactions
```

Testele HTTP creează produse unice și le șterg în finally. Evenimentele istorice rămân. Testul tranzacțional provoacă o eroare de validare în a doua scriere și verifică rollback-ul primei; nu lasă documente.

## Circuit Breaker izolat

```sh
python3 scripts/verify_breaker.py
```

Creează numai containerele fixture din proiectul Compose `pad-breaker-test`. Un backend returnează inițial 503. După recuperarea lui se verifică faptul că gateway-ul încă returnează 503 în starea OPEN, apoi revine la 200. Containerele și rețeaua fixture sunt eliminate la final. Nu defectează API-urile active.

## Failover pe servicii active — întreruperi intenționate

Execută numai într-o fereastră explicit acceptată, fără alte demonstrații în curs:

```sh
python3 -m scripts.verify_resilience --execute
```

Scriptul oprește și repornește în `finally`, pe rând:

- `api1`: verifică discovery și continuitatea routerului/middleware-ului;
- PRIMARY-ul curent din `rs0`, `rs1`, `rs2`: verifică alegerea unui nou PRIMARY;
- `mongos`: verifică folosirea routerului alternativ;
- Redis: verifică fallback-ul, scrierea fără Redis și imposibilitatea reapariției cache-ului vechi.

Nu rulează `down -v`, nu șterge volume și nu folosește `force` la reconfigurarea replica set-urilor. Întreruperi tranzitorii în timpul alegerilor sunt posibile și trebuie explicate, nu ascunse.

## Teorie corelată cu implementarea

- REST: resurse și metode; `201 + Location`, `404`, `409`, `412`, `415`, `422`, `428`, `503`.
- JSON/XML: reprezentări diferite ale aceleiași resurse; Content-Type și Accept au roluri diferite.
- Paginare: offset/limit sunt executate în MongoDB; ordonare stabilă după `_id`. Offset mare rămâne costisitor; cursor pagination este o extensie posibilă.
- Reverse/smart proxy: rutare, discovery, distribuție și health checks, fără ca Postman să selecteze instanța.
- Cache: cache-aside pentru pagini, TTL și generație tranzacțională. HIT evită citirea paginii, nu citirea generației.
- Prioritate: cozi locale reale, fără preempțiune; maximum trei selecții high când normal așteaptă. Nu confunda cu prioritatea regulilor Traefik.
- Replicare: copii fizice și alegeri cu majoritate. Sharding: partiții diferite. Cele trei baze logice nu sunt copii fizice independente.
- CAP: scrierile cu majority necesită majoritate; snapshot-ul asigură citiri coerente la un moment dat, nu disponibilitate nelimitată. Nu promite simultan consistență strictă și disponibilitate la orice partiționare.
- Data mart: evenimente istorice și snapshot-uri de inventar. Nu inventează istoricul anterior migrării și nu este un DW enterprise multi-sursă.
- CORS: relevant browserelor cu alt origin; Postman nu are această restricție. Lista origin-urilor permise se configurează explicit.
- Redis: MSET setează mai multe string-uri atomic; LTRIM operează pe liste, XTRIM pe streams. Aplicația utilizează GET/SETEX, nu aceste operații.

## Limitele infrastructurii locale

Toate componentele rulează pe un singur calculator. Cele două gateway-uri Docker au porturi diferite; clientul nu are un VIP Docker cu failover automat. Kubernetes are două replici gateway sub același Service, însă port-forward este un tunel de dezvoltare către un Pod și trebuie redeschis dacă acel Pod dispare. Pentru HA între calculatoare sunt necesare noduri/hosturi distincte și un load balancer extern.

MongoDB și Redis rămân în Docker, accesate din Kubernetes; nu sunt StatefulSets în cluster. Porturile administrative Docker sunt limitate la loopback; pentru publicare sunt necesare TLS, autentificare și secrete administrate separat.
