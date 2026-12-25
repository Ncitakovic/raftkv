# Milestone 5 (Kubernetes), objašnjeno

Ovaj dokument objašnjava šta je urađeno u milestone-u 5, jednostavno i sa primerima. Detaljan dizajn (na engleskom) je u [DESIGN.md](DESIGN.md), sekcija 6. Brojevi linija (`fajl:linija`) važe za stanje koda u trenutku merge-a milestone-a 5. Putanje su skraćene:
- `server/HealthReporter.java` znači `src/main/java/io/github/ncitakovic/raftkv/server/HealthReporter.java`;
- `test:` ispred putanje znači `src/test/java/io/github/ncitakovic/raftkv/...`.

---

## 1. Šta milestone 5 radi (za nekog ko ne zna Raft)

Do milestone-a 4 klaster od 3 čvora je radio u Docker-u, a čvorove smo kvarili ručno, iz testa. U milestone-u 5 isti klaster radi na **Kubernetes-u**, i to pod kvarovima koje pravi sam Kubernetes:
- pod se obriše i napravi ponovo;
- rolling update zameni sve podove, jedan po jedan;
- čvor (mašina) se isprazni za održavanje (`drain`);
- svi podovi padnu odjednom.

Obećanja ostaju ista kao u milestone-u 4: **potvrđen upis se nikad ne gubi**, a **istorija klijentskih operacija je linearizabilna**. Proverava ih isti checker.

Šta je bilo potrebno:

1. **Stabilan identitet i disk po čvoru.**
   - StatefulSet daje podove `raftkv-0`, `raftkv-1` i `raftkv-2`. Ime ostaje isto i kad se pod napravi ponovo.
   - Svaki pod ima svoj PersistentVolumeClaim (disk). Na njemu su Raft log, term i glas.
   - Novi `raftkv-0` zato nastavlja tačno tamo gde je stari stao. Pravilo „term i glas su na disku pre odgovora“ važi samo ako disk preživi pod.
2. **Kubernetes mora da zna kad je pod stvarno spreman.**
   - Dve gRPC health provere. **Liveness** (`""`) znači „proces radi“. **Readiness** (`raftkv-quorum`) znači „ovaj čvor je leader ili zna ko je leader u svom termu“, tj. deo je kvoruma.
   - Rolling update menja sledeći pod tek kad je prethodni ponovo u kvorumu. Bez toga bi Kubernetes mogao da ugasi dva od tri čvora i klaster bi ostao bez većine.
3. **Kubernetes ne sme da obori većinu.**
   - PodDisruptionBudget `maxUnavailable: 1`: `drain` sme da skine samo jedan pod istovremeno. Rolling update ne gleda PDB; on sam ide pod po pod i čeka readiness.
   - Obavezni anti-affinity: svaki pod je na drugom čvoru, pa gubitak jednog čvora košta samo jednog člana.
4. **Test na pravom Kubernetes-u.**
   - kind (Kubernetes in Docker): 1 control plane i 3 workera, lokalno i u CI-ju.
   - `KubernetesIT` vrti pet rundi kvarova, sa istim klijentima i istim checker-om kao Docker test.

Usput je nađen i ispravljen **bag koji se vidi samo na Kubernetes-u**: restartovani pod dobije novu IP adresu, a gRPC je ostajao zaglavljen na staroj, ponekad i nekoliko minuta (odeljak 3b).

---

## 2. Mapa koda

**Proizvodni kod (`src/main`) i manifesti:**

| Fajl | Šta radi |
|---|---|
| `raft/ClusterConfig.java` | `RAFTKV_PEERS` sme da sadrži i ovaj čvor; njegov unos se proveri i preskoči (`:65`). Svi podovi tako dele istu listu, a StatefulSet ima samo jedan šablon. |
| `raft/StatusListener.java` | `RaftNode` javlja svaku **promenu** statusa (uloga, term, poznat leader) i jednom gašenje čvora. Javlja se na Raft niti, bez polling-a. |
| `raft/RaftNode.java` | `publishStatus` (`:841`) zove listener samo kad se status promeni; `stopped()` (`:833`) kod gašenja ili fail-stop-a. |
| `server/HealthReporter.java` | Pretvara status u health odgovore. Liveness je `SERVING` od starta servera, a `NOT_SERVING` posle gašenja ili fail-stop-a, i kad se fail-stop desi pre nego što serveri krenu (npr. oštećen snapshot). Readiness je `SERVING` tačno kad status ima leader-a (`:44`). |
| `server/GrpcRaftTransport.java` | Ispravka iz koraka 2: kanal ka peer-u koji ne odgovara duže od 1 s se zatvori i otvori novi (`:62`, `Peer.channel()` na `:171`). |
| `deploy/k8s/statefulset.yaml` | 3 replike, `Parallel`, anti-affinity (`:27`), ID iz imena poda (`:52`), zajednički `RAFTKV_PEERS` (`:54`), probe (`:70`–`86`), hardening (`:100`), disk po podu (`:113`). |
| `deploy/k8s/services.yaml` | `raftkv-peers` (headless, `publishNotReadyAddresses`, `:12`) za Raft saobraćaj, i `raftkv` (ClusterIP) za klijente. |
| `deploy/k8s/pdb.yaml`, `namespace.yaml` | PDB `maxUnavailable: 1`; namespace prima samo podove koji ispunjavaju „restricted“ Pod Security Standard. |
| `deploy/kind/kind-config.yaml`, `up.sh` | kind klaster (1 + 3), build i učitavanje image-a, `kubectl apply -k`, čekanje rollout-a. |
| `Dockerfile` | Korisnik sa fiksnim UID-om 10001 (Kubernetes tako može da proveri `runAsNonRoot`). |

**Testovi:**

| Klasa | Šta radi |
|---|---|
| `test:server/HealthReporterTest` | Readiness kroz izbore i terme, liveness posle gašenja (preko in-process gRPC-a). |
| `test:server/GrpcRaftTransportTest` | Kanal se zameni tačno posle 1 s neuspeha; odgovor resetuje odbrojavanje; druge greške ne menjaju kanal. Sat je lažan. |
| `test:chaos/KubeCluster` | Upravlja podovima preko `kubectl`. Po jedan nadgledan `port-forward` za svaki pod. Kvarovi: delete, rollout restart, drain/uncordon, delete svih. Logovi preko `kubectl exec cat`. |
| `test:chaos/KubernetesIT` | Pet rundi (profil `k8s`): `DELETE_LEADER`, `DELETE_RANDOM_POD`, `ROLLING_RESTART`, `DRAIN_LEADER_NODE`, `DELETE_ALL_PODS`. |
| `test:chaos/ChaosChecks` | Zajedničko za Docker i Kubernetes test: petlje klijenata, provera izgubljenih upisa, jedino čekanje u stvarnom vremenu. |
| `.github/workflows/ci.yml` | Job `k8s`: instalira kind (proverena verzija i checksum), `up.sh`, pa `KubernetesIT` N puta zaredom. |

---

## 3. Tri toka korak po korak

### (a) Pod se pokreće i postaje „ready“

1. StatefulSet napravi `raftkv-0`, `-1` i `-2` istovremeno (`podManagementPolicy: Parallel`).
   - Redom ne bi išlo: `raftkv-1` bi čekao da `raftkv-0` bude ready, a `raftkv-0` ne može biti ready bez većine, tj. bez `raftkv-1`. To je deadlock.
2. Svaki pod dobije `RAFTKV_NODE_ID` iz svog imena (downward API) i istu listu `RAFTKV_PEERS=raftkv-0=raftkv-0.raftkv-peers:50052,...`. `ClusterConfig.fromEnv` izbaci sopstveni unos (`raft/ClusterConfig.java:65`).
3. Imena `raftkv-N.raftkv-peers` moraju da rade i dok pod **nije** ready. Zato headless servis ima `publishNotReadyAddresses: true`. Inače nijedan pod ne bi mogao da nađe druge, ne bi bilo leader-a, a bez leader-a nijedan pod ne bi bio ready.
4. Startup proba (`""`, svake 2 s, do 2 min) daje vreme za čitanje loga pre nego što liveness počne da se računa.
5. Čvorovi izaberu leader-a. Svaka promena statusa ide kroz `StatusListener` do `HealthReporter.statusChanged` (`server/HealthReporter.java:49`).
6. Kad status ima `leaderId`, readiness postaje `SERVING`. Kubelet to vidi na sledećoj probi (svake 2 s) i pod postaje ready.
7. Ako pod pređe u noviji term a još nije čuo novog leader-a, `leaderId` je prazan i readiness je `NOT_SERVING`. `RaftNode` čuva leader-a samo za tekući term. Mutacija „readiness ignoriše term“ pada u 3 testa.

### (b) Restartovan pod i nova IP adresa (bag nađen na kind-u)

1. Leader šalje heartbeat `raftkv-1`-u svakih 50 ms.
2. `kubectl delete pod raftkv-1`. Novi `raftkv-1` dobije **novu IP adresu**, a dok stari ne nestane, ime kratko uopšte ne postoji u DNS-u.
3. **Pre ispravke:**
   - gRPC (`pick_first`) je napravio novu vezu ka novoj adresi, i ona je bila `READY` za oko 4 s.
   - Stara veza ka staroj adresi je, međutim, nastavila da se povezuje, jer ju je `resetConnectBackoff` posle svakog neuspelog poziva ponovo budio.
   - Svaki njen neuspeh je ceo kanal vraćao u `TRANSIENT_FAILURE`, pa su svi pozivi odmah padali.
   - Restartovani pod je zato čuo leader-a tek posle 13–27 s, a u rolling restartu ponekad posle nekoliko minuta. Rollout se zaglavio, jer sledeći pod čeka da prethodni bude ready.
   - Uzrok je nađen iz gRPC-ovog trace loga (`ChannelLogger` na `FINEST`).
4. **Ispravka** (`server/GrpcRaftTransport.java`):
   - svaki peer pamti od kad pozivi padaju sa `UNAVAILABLE` ili `DEADLINE_EXCEEDED` (`Peer.failed`, `:185`);
   - svaki odgovor briše to vreme (`succeeded`, `:191`);
   - poziv ka peer-u koji pada bar `RECONNECT_AFTER` = 1 s prvo zatvori stari kanal i otvori nov (`:171`–`180`). Nov kanal ponovo pita DNS i nema ništa od stare adrese.
5. **Posle ispravke:** restartovan pod čuje leader-a za 0,01–0,36 s, a ceo rolling restart traje 13–18 s.
6. Testovi koriste fabriku kanala i lažni sat, pa su deterministički. Pet mutacija (nikad ne menjaj kanal, menjaj odmah, odgovor ne resetuje, svaki neuspeh resetuje odbrojavanje, svaka greška se računa) pada u bar jednom testu.

### (c) Kubernetes runda: svi podovi obrisani odjednom

`KubernetesIT`, runda `DELETE_ALL_PODS` (`test:chaos/KubernetesIT.java`):

1. Pokrene se 4 klijenta koji prate leader-a i po jedan vezan čitač za svaki pod. Svi idu kroz `kubectl port-forward` na fiksnim lokalnim portovima.
2. Posle 3 s: `kubectl delete pods -l app.kubernetes.io/component=node --wait=true`. Sva tri procesa dobiju `SIGTERM` i ugase se, a StatefulSet odmah pravi nove podove nad **istim** diskovima.
3. Dok podova nema, svaki poziv daje `UNAVAILABLE`, i ishod ostaje **otvoren**. `KubeCluster` svakih 300 ms poredi svaki port-forward sa podom tog imena po UID-u. Kad novi pod radi, pokrene novi forward i resetuje backoff kanala (`test:chaos/KubeCluster.java:157`–`170`).
4. Novi podovi učitaju log, term i glas sa diska, izaberu leader-a u većem termu, i leader upiše NOOP. Upisi nastavljaju posle 4,5–6,6 s.
5. Test čeka da sva tri poda budu ready (6,5–8,6 s posle početka kvara), proveri da su sva tri **nova** (novi UID, `:200`), pa pusti klijente još 5 s.
6. Na kraju se proverava:
   - checker na celoj istoriji;
   - da se svaki potvrđen upis i dalje čita;
   - da ima bar 20 potvrđenih upisa, i bar jedan posle oporavka klastera (`:237`);
   - da su Raft logovi sva tri poda identični;
   - **da svaki ključ iz četiri ranije runde čita tačno vrednost koju je imao na kraju svoje runde** (`assertEarlierRoundsSurvived`, `:249`).
7. **Šta bi bilo sa greškom:** mutacija „Get se služi lokalno na čvoru koji misli da je leader“ pada baš ovde, 3 od 3 puta. Posle restarta svih podova novi leader ima potvrđene upise u logu, ali ih još nije primenio na mapu. Lokalno čitanje tada vrati „absent“ za ključ čiji je upis potvrđen pre restarta. ReadIndex to sprečava: čita tek kad je primenjen commit indeks potvrđen od većine, i tek kad je commit-ovan NOOP novog leader-a.

---

## 4. Pet najvažnijih pravila/invarijanti i gde su u kodu

| # | Pravilo | Zašto | Gde |
|---|---|---|---|
| 1 | **Readiness = član kvoruma** (leader, ili zna leader-a svog terma). Liveness ne zavisi od Raft-a, osim posle fail-stop-a. | Rolling update i PDB broje ready podove. Da je readiness samo „proces radi“, Kubernetes bi mogao da ugasi sledeći pod pre nego što se prethodni vratio u Raft. Da liveness zavisi od Raft-a, particija bi naterala Kubernetes da restartuje zdrave podove. | `server/HealthReporter.java:44`, `:49`, `:54`; `deploy/k8s/statefulset.yaml:70`–`86` |
| 2 | **Imena peer-a rade i pre nego što je pod ready** (`publishNotReadyAddresses`), a podovi kreću istovremeno (`Parallel`). | Pod je ready tek kad postoji leader, a leader-a nema bez većine. Uslov „ready pre DNS-a“ ili „redom“ bi bio deadlock. | `deploy/k8s/services.yaml:12`, `statefulset.yaml:13` |
| 3 | **Disk po podu, i pod ostaje na čvoru gde je disk.** | Term, glas i log moraju preživeti pod. Inače bi restartovan čvor mogao da glasa dvaput u istom termu. U `drain` rundi pod čeka da se njegov čvor vrati, umesto da krene prazan negde drugde. | `statefulset.yaml:113`; provera u `test:chaos/KubernetesIT.java` (isti čvor posle drain-a) |
| 4 | **Nikad više od jednog člana van stroja:** PDB `maxUnavailable: 1` i obavezni anti-affinity. | 3 čvora podnose 1 kvar. `drain` poštuje PDB, rolling update sam ide pod po pod i čeka readiness, a anti-affinity znači da gubitak jednog Kubernetes čvora košta samo jedan Raft glas. | `deploy/k8s/pdb.yaml:9`, `statefulset.yaml:27` |
| 5 | **Peer koji ne odgovara 1 s dobija potpuno nov kanal.** | Na Kubernetes-u se ista DNS adresa vraća sa novom IP adresom. Stari kanal može da ostane zaglavljen na staroj adresi. | `server/GrpcRaftTransport.java:62`, `:171`–`192` |

Dodatno, u testu:
- **Svako pokretanje ima svoj ID u ključevima i vrednostima** (`test:chaos/KubernetesIT.java:92`). Klaster i njegovi diskovi žive duže od jednog pokretanja testa. Bez ID-a bi drugo pokretanje pročitalo vrednosti prvog, i checker bi (s pravom) rekao „pročitano pre nego što je upisano“.
- **Test proverava i sam kvar:** obrisan ili ispražnjen leader mora biti zamenjen drugim podom (`:186`), a svaki pogođeni pod mora imati nov UID (`:200`).

---

## 5. Šta testovi dokazuju, a šta NE

**Ukupno:** `./mvnw verify` daje 2524 testa, 0 grešaka. Plus `./mvnw verify -Pchaos` (6 Docker rundi) i `./mvnw verify -Pk8s` (5 Kubernetes rundi).

**Dokazuju:**
- **Kubernetes kvarovi ne gube potvrđene upise i ne kvare linearizabilnost:**
  - lokalno (Windows, Docker Desktop, kind): **10 uzastopnih pokretanja, 50/50 rundi zeleno** (plus 4 ranija pokretanja dok je test pravljen);
  - na CI-ju (Linux, kind): **10 uzastopnih pokretanja, 50/50 rundi zeleno** (ručno pokretanje sa `k8s_runs = 10`, oko 81 s po pokretanju). Na CI-ju su brojke nešto bolje: obrisan leader 0,25–0,61 s, rolling restart 12 s, svi podovi 3,1–4,6 s. Jednom je brisanje follower-a dalo 1,0 s bez potvrđenog upisa, a ostalih devet puta najviše 0,41 s. Uzrok nije istraživan, jer se merenja ne proveravaju kao uslov testa.
- **Posle brisanja svih podova svi stari podaci su tu:** svaki ključ iz ranijih rundi, a to je 256 ključeva po pokretanju.
- **Kvar zaista deluje:** obrisan i ispražnjen leader je zamenjen, svi pogođeni podovi su novi, a ispražnjen pod se vraća na isti čvor.
- **Testovi hvataju greške** (mutacije, nisu commit-ovane):

  | Mutacija | Rezultat |
  |---|---|
  | Readiness ignoriše term leader-a | 3 testa padaju (`HealthReporterTest`) |
  | Listener ne čuje gašenje čvora | 2 testa |
  | Liveness ostaje `SERVING` posle gašenja | 1 test |
  | Svaki status se javlja, i kad se ne promeni | 3 testa |
  | Transport: 5 mutacija ponovnog povezivanja | svaka pada u 1–2 testa |
  | Get lokalno na čvoru koji misli da je leader | `KubernetesIT`: runda `DELETE_ALL_PODS`, 3 od 3 pokretanja |

- **Merenja** (kind na laptopu, kroz `port-forward`, lokalna serija od 10 pokretanja):

  | Runda | Najduži period bez potvrđenog upisa | Svi podovi ponovo ready |
  |---|---|---|
  | Obrisan leader | 0,38–0,85 s | 4,9–7,0 s |
  | Obrisan nasumičan pod (4 puta leader, 6 puta follower) | 0,12–0,54 s | 4,6–6,5 s |
  | Rolling restart (sva 3) | 0,37–0,78 s | 13,0–16,6 s |
  | Drain čvora sa leader-om | 0,34–0,88 s | 10,2–12,8 s (od toga 5 s čekanja) |
  | Svi podovi obrisani | 4,5–5,7 s | 6,5–7,7 s |

  Ceo rolling restart košta koliko i jedna promena leader-a.

**NE dokazuju:**
- **Ponašanje na pravom cloud klasteru.** kind je jedna mašina. Diskovi su lokalni (`local-path`), a mreža je Docker mreža. Nema zona, mrežnih diskova ni prave latencije.
- **Mrežne particije između podova.** One su tema milestone-a 4 (simulacija i Docker) i ovde se ne ponavljaju.
- **Apsolutne brojke za produkciju.** `kubectl port-forward` ide kroz API server i dodaje kašnjenje, pa su merenja relativna.
- **Skaliranje.** `replicas` mora ostati 3 i odgovarati `RAFTKV_PEERS`. Promena članstva nije podržana.
- **Leadership transfer.** Kad se leader ugasi, ostali čekaju istek izbora (150–300 ms). To se vidi u merenjima, ali je kratko.

---

## 6. Poznata ograničenja i šta dolazi u milestone 6

**Ograničenja danas:**
- **Nema leadership transfer-a** (`TimeoutNow`). Rolling update zato košta jedan istek izbora po leader-u.
- **Nema promene članstva:** StatefulSet se ne sme skalirati.
- **Leader hint je i dalje samo ID čvora.** Na Kubernetes-u se ID pretvara u adresu po konvenciji: `<id>.raftkv-peers.<namespace>.svc:50051`.
- **Nema TLS-a** između čvorova ni prema klijentima. Nema Helm chart-a ni operatora.
- **Resursi:** Docker Desktop ovde ima oko 2,8 GB. kind sa 3 poda koristi oko 1,6 GB, a ostali kontejneri su morali da se ugase. `./mvnw verify` i kind ne mogu istovremeno na ovom laptopu.
- **Kubernetes test čeka u stvarnom vremenu**, kao i Docker test. Sva čekanja idu kroz `ChaosChecks.pause`.

**Milestone 6 (snapshot-ovi i merenja):**
- snapshot state machine-a i odbacivanje starog dela loga; `InstallSnapshot` za follower-e koji mnogo zaostaju;
- protok i latencija (p50/p99) za 1, 3 i 5 čvorova, i vreme prelaska na novog leader-a;
- group commit i poređenje cene `fsync`-a.

---

## 7. Osam pitanja za intervju (sa kratkim odgovorima)

1. **Zašto StatefulSet, a ne Deployment?**
   Raft čvor ima identitet: ID, glas i log. StatefulSet daje stabilna imena (`raftkv-0`), stabilan DNS (`raftkv-0.raftkv-peers`) i disk vezan za ime. Kad se pod napravi ponovo, dobije isti disk. Deployment daje nasumična imena i deljene ili nikakve diskove, pa bi restartovan čvor mogao da zaboravi za koga je glasao.

2. **Šta ti je readiness, a šta liveness, i zašto ih ne spojiš?**
   Liveness: proces radi i nije u fail-stop-u. Ako padne, Kubernetes restartuje pod. Readiness: čvor je u kvorumu, tj. leader je ili zna leader-a svog terma. Ako padne, pod se ne broji kao dostupan za PDB i rolling update. Da je liveness vezan za Raft, particija bi naterala Kubernetes da restartuje zdrave čvorove, i to baš kad je klasteru najteže.

3. **Zašto `podManagementPolicy: Parallel`?**
   Podrazumevani `OrderedReady` pokreće `raftkv-1` tek kad je `raftkv-0` ready. A `raftkv-0` je ready tek kad postoji leader, za šta treba većina, dakle i `raftkv-1`. To je deadlock. Rolling update i dalje ide pod po pod, jer ga kontroliše `updateStrategy`, ne `podManagementPolicy`.

4. **Kako PodDisruptionBudget štiti kvorum?**
   `maxUnavailable: 1` znači da eviction API (koji koriste `drain` i autoscaler-i) neće izbaciti drugi pod dok prvi nije ponovo ready. Pošto je ready = u kvorumu, 2 od 3 su uvek u kvorumu. Rolling update StatefulSet-a čeka readiness sam po sebi. PDB pokriva sve ostale dobrovoljne prekide.

5. **Koji bag si našao samo na Kubernetes-u?**
   Restartovan pod dobije novu IP adresu pod istim imenom. gRPC-ov `pick_first` je pravio vezu ka novoj adresi, ali je stara veza, probuđena našim `resetConnectBackoff`, stalno vraćala kanal u `TRANSIENT_FAILURE`. Restartovan pod je čekao 13 s do nekoliko minuta. Našao sam to iz gRPC-ovog trace loga. Rešenje: posle 1 s neuspeha zatvorim kanal i otvorim nov. Sa tim je rolling restart pao sa „zaglavljen“ na 13–18 s. Testovi koriste lažni sat i fabriku kanala, pa nema čekanja.

6. **Kako znaš da Kubernetes test nešto hvata?**
   Mutacija: Get se služi lokalno na čvoru koji misli da je leader. Pada runda brisanja svih podova, 3 od 3 puta: novi leader odgovara pre nego što primeni log. Usput sam našao i lažnu grešku. Klaster čuva podatke između pokretanja, pa je drugo pokretanje sa istim imenima ključeva čitalo stare vrednosti. Zato svako pokretanje sada ima svoj ID. Test proverava i sam kvar: leader je zamenjen, podovi imaju nov UID, a klijenti su radili i posle oporavka.

7. **Zašto je brisanje svih podova najopasnija runda?**
   Nijedan čvor ne preživi u memoriji, pa sve zavisi od diska: log, term i glas. To je jedina runda gde novi leader kreće od praznog state machine-a i mora prvo da primeni log. Zato baš tu pada mutacija sa lokalnim čitanjem. Test posle toga proverava i sve ključeve iz ranijih rundi.

8. **Šta bi dodao za produkciju?**
   Leadership transfer pri gašenju, da rolling update ne čeka istek izbora. TLS (mTLS između čvorova). Adresu u leader hint-u umesto DNS konvencije. Promenu članstva, da bi skaliranje bilo moguće. Mrežne diskove i raspored po zonama (topology spread). I metrike, npr. term, commit indeks i kašnjenje replikacije.

---

## 8. „Šta da proverim sam“

Sve komande se pokreću iz korena projekta (u Git Bash-u). Potrebni su Docker, [kind](https://kind.sigs.k8s.io/) i `kubectl`; za ručne provere i [grpcurl](https://github.com/fullstorydev/grpcurl).

**1. Klaster na kind-u (~2–5 min prvi put):**
```bash
SNAPSHOT_THRESHOLD=50 deploy/kind/up.sh # po potrebi i KIND=/putanja/do/kind; prag 50 treba testu iz koraka 5
kubectl -n raftkv get pods -o wide      # raftkv-0, -1, -2, svaki na svom čvoru, READY 1/1
```

**2. Readiness i liveness ručno:**
```bash
kubectl -n raftkv port-forward pod/raftkv-0 50051:50051 &
grpcurl -plaintext -d '{"service":"raftkv-quorum"}' localhost:50051 grpc.health.v1.Health/Check   # SERVING
grpcurl -plaintext -d '{"service":""}' localhost:50051 grpc.health.v1.Health/Check                # SERVING
```

**3. Upis, pa brisanje leader-a:**
```bash
grpcurl -plaintext -d '{"key":"x","value":"MQ=="}' localhost:50051 raftkv.v1.KeyValue/Put
# follower odgovara FailedPrecondition sa raftkv-leader-id: raftkv-N; uradi port-forward na raftkv-N
kubectl -n raftkv delete pod raftkv-N
kubectl -n raftkv get pods -w          # novi raftkv-N je ready za nekoliko sekundi
```
`Get` za `x` na novom leader-u vraća `MQ==`.

**4. Rolling restart:**
```bash
time kubectl -n raftkv rollout restart statefulset/raftkv && kubectl -n raftkv rollout status statefulset/raftkv
```
Očekivano: 13–18 s, pod po pod.

**5. Kubernetes test (~2 min):** od milestone-a 6 svaka runda mora da napravi snapshot, pa klaster mora biti podignut sa `SNAPSHOT_THRESHOLD=50` (korak 1). Sa podrazumevanim pragom (10 000) test pada sa „no snapshot this round“.
```bash
./mvnw verify -Pk8s -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false
```
Očekivano: `Tests run: 5, Failures: 0` u `KubernetesIT`, a pre toga merenja, npr.:
```
DELETE_LEADER (hit raftkv-2; leader before raftkv-2, after raftkv-0): ... longest stretch 531 ms; all pods ready 6614 ms after the fault began; ...
DELETE_ALL_PODS (hit raftkv-0, raftkv-1, raftkv-2; leader before raftkv-0): ... longest stretch 5279 ms; ...
```

**6. Da li Kubernetes test hvata zastarelo čitanje** (samo na čistom radnom stablu!):
U `src/main/java/io/github/ncitakovic/raftkv/store/RaftKvStore.java`, u metodi `read`, pre `return` dodaj:
```java
if (node.status().role() == io.github.ncitakovic.raftkv.raft.Role.LEADER) {
    return CompletableFuture.completedFuture(stateMachine.get(key));
}
```
Zatim `RESTART=1 deploy/kind/up.sh` (novi image u podove) i komanda iz koraka 5. Očekivano: `DELETE_ALL_PODS: NOT linearizable, key ...`. Vrati izmenu i ponovo `RESTART=1 deploy/kind/up.sh`:
```bash
git checkout -- src/main/java/io/github/ncitakovic/raftkv/store/RaftKvStore.java
```

**7. Na CI-ju više puta:** u GitHub-u: Actions → CI → Run workflow → `k8s_runs: 10`. Job `k8s` pokrene test 10 puta zaredom i staje na prvom padu. Izveštaji ostaju kao artifact `k8s-reports`.

**8. Sve ukloni:**
```bash
kind delete cluster --name raftkv
```
