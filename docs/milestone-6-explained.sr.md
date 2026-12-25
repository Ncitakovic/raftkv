# Milestone 6 (snapshot-ovi, group commit, merenja), objašnjeno

Ovaj dokument objašnjava šta je urađeno u milestone-u 6, jednostavno i sa primerima. Detaljan dizajn (na engleskom) je u [DESIGN.md](DESIGN.md), sekcija 7, a merenja u [BENCHMARKS.md](BENCHMARKS.md). Brojevi linija (`fajl:linija`) važe za stanje koda u trenutku merge-a milestone-a 6. Putanje su skraćene:
- `raft/RaftNode.java` znači `src/main/java/io/github/ncitakovic/raftkv/raft/RaftNode.java`;
- `test:` ispred putanje znači `src/test/java/io/github/ncitakovic/raftkv/...`.

---

## 1. Šta milestone 6 radi (za nekog ko ne zna Raft)

Do milestone-a 5 svaki čvor je čuvao **ceo** Raft log zauvek. Posle milion upisa log ima milion zapisa. Restartovan čvor mora sve da ih ponovo primeni, a čvor koji je dugo bio odsečen mora sve da ih dobije od leader-a. Milestone 6 rešava to i meri koliko sistem zapravo može.

Četiri stvari:

1. **Snapshot i skraćivanje loga.**
   - Kad čvor primeni još 10 000 zapisa, sačuva **snapshot**: celo stanje ključ-vrednost mape u jednom fajlu, uz indeks i term poslednjeg zapisa koji pokriva.
   - Posle toga iz loga briše sve zapise do tog indeksa. Log počinje od „osnove“ (base).
   - Restart sada znači: učitaj snapshot, pa primeni samo zapise posle njega.
   - Svaki čvor to radi sam, nezavisno od ostalih.
2. **`InstallSnapshot`.**
   - Ako follower zaostane toliko da leader više nema zapise koji mu trebaju (obrisani su), leader mu pošalje svoj snapshot, u delovima (chunk-ovima).
   - Follower ga sačuva, zameni svoje stanje i nastavlja sa običnom replikacijom.
3. **Group commit.**
   - Najskuplja stvar pri upisu je `fsync` (čekanje da disk potvrdi da je zapis stvarno na disku). Do sada je leader radio jedan `fsync` po upisu.
   - Sada leader skupi sve predloge koji čekaju i upiše ih zajedno, uz **jedan** `fsync`. Pod opterećenjem: 8 puta više upisa u sekundi na jednom čvoru i oko 4 puta na tri i pet čvorova.
4. **Merenja.**
   - Alat za opterećenje meri protok i latenciju za klastere od 1, 3 i 5 čvorova u Docker-u, sa i bez group commit-a, kao i vreme prelaska na novog leader-a posle pada starog.

Usput je dodat i **check-quorum**: leader koji 300 ms nije čuo većinu sam odstupa. Nađen je zahvaljujući simulaciji (odeljak 3c).

---

## 2. Mapa koda

**Snapshot na disku:**
- `log/Snapshot.java`: record (indeks, term, bajtovi), plus `chunk(offset, dužina)` za slanje u delovima.
- `log/SnapshotFile.java`: format fajla `snapshot` ("RSNP", verzija, indeks, term, dužina, podaci, CRC32). Upis ide preko `snapshot.tmp`, `fsync` i atomskog rename-a. `load` (`:81`) odbija oštećen fajl.
- `log/AtomicFiles.java`: atomsko premeštanje fajla plus `fsync` direktorijuma (koriste ga i snapshot i log i `PersistentState`).
- `log/RaftLog.java`: format v2 ima osnovu (base indeks i term) u zaglavlju. `compactUpTo` (`:323`) briše zapise do osnove. `resetTo` (`:342`) briše ceo log i počinje posle snapshot-a. Oba prepisuju fajl preko privremenog fajla i rename-a. `append(List)` (`:250`) upisuje više zapisa uz jedan `fsync`.
- `raft/StateMachine.java` i `store/KvStateMachine.java`: `snapshot()` (`:66`) vraća enkoder stanja (ključevi sortirani, pa je kodiranje determinističko), a `restore` zamenjuje mapu.
- `raft/SnapshotStore.java`: gde se snapshot čuva (direktorijum čvora, ili nigde u testovima).

**Raft (`raft/RaftNode.java`):**
- `recoverFromSnapshot` (`:314`): pri startu učita snapshot, vrati state machine i postavi `commitIndex = lastApplied = indeks snapshot-a`.
- `maybeTakeSnapshot` (`:352`): posle primene zapisa proveri prag. Na Raft niti uzme stanje, a zaseban writer thread ga kodira i upiše.
- `onSnapshotSaved` (`:385`): kad je fajl na disku, Raft nit skrati log. `onSnapshotFailed` (`:405`): fail-stop.
- `sendSnapshotChunk` (`:1037`): leader šalje follower-u koji je iza osnove jedan chunk po jedan, a ponovo šalje neodgovoreni tek posle `electionTimeoutMax`.
- `onInstallSnapshot` (`:611`) i `installSnapshot` (`:665`): follower prima chunk-ove, kad stigne poslednji sačuva snapshot, skrati ili obriše log i vrati stanje.
- `raft/SnapshotReceiver.java`: sklapa chunk-ove po offset-u.
- `propose` (`:502`) i `flushBatch` (`:528`): group commit.
- `heardFromMajority` (`:920`): check-quorum.

**Mreža:** `raft.proto` dobija `rpc InstallSnapshot`; `server/GrpcRaftTransport.java` mu daje rok od 2 s (chunk od 1 MiB ne stane u 100 ms heartbeat-a).

**Konfiguracija:** `RaftConfig` (`snapshotThreshold`, `snapshotChunkBytes`, `groupCommit`), env `RAFTKV_SNAPSHOT_THRESHOLD` (podrazumevano 10 000) i `RAFTKV_GROUP_COMMIT` (podrazumevano `true`).

**Testovi:**
- `test:raft/RaftNodeSnapshotTest.java`, `RaftNodeGroupCommitTest.java`, `RaftNodeCheckQuorumTest.java`, `SnapshotReceiverTest.java`, `test:log/SnapshotFileTest.java`;
- simulacija: `test:raft/SimulatedCluster.java` (snapshot-ovi i nove invarijante), `ClusterSnapshotTest.java`, `ClusterWorkloadTest.java` (svaki četvrti seed sa snapshot-ovima);
- merenja: `test:bench/` (alat) i `test:chaos/BenchmarkIT.java`;
- Docker i Kubernetes: `test:chaos/NodeLog.java` i `ChaosChecks.logsDisagree` porede logove skraćene na različitim mestima.

---

## 3. Tri toka korak po korak

### (a) Čvor pravi snapshot

Prag je 10 000 (u testovima 5–50). Čvor je upravo primenio zapis 10 000.

1. `maybeTakeSnapshot`: `lastApplied − osnova ≥ prag`, a nijedan snapshot se trenutno ne piše. Na **Raft niti** se uzme stanje mape (`stateMachine.snapshot()`) i zapamti indeks i term (10 000, recimo term 3). To mora na Raft niti, jer samo ona menja stanje; tako su stanje i indeks sigurno usklađeni.
2. Kodiranje i upis idu na **writer niti** (da Raft nit ne čeka disk): `SnapshotFile.write` piše `snapshot.tmp`, radi `fsync`, preimenuje u `snapshot` i radi `fsync` direktorijuma.
3. Writer vrati rezultat Raft niti: `onSnapshotSaved`. Tek sada `RaftLog.compactUpTo(10000, 3)` prepiše log fajl tako da počinje od osnove 10 000.
4. Redosled je bitan: **prvo snapshot, pa skraćivanje.** Ako čvor padne između, ostaje ceo log i novi snapshot, što je u redu. Obrnut redosled bi mogao da ostavi skraćen log bez snapshot-a, a to su izgubljeni podaci.
5. Ako upis snapshot-a ne uspe, čvor se zaustavlja (fail-stop), kao i kad ne uspe upis loga.

Snapshot pokriva samo **primenjene** zapise. Primenjeni su samo commit-ovani, a commit-ovani se nikad ne menjaju. Zato snapshot nikad ne sadrži nešto što bi kasnije moralo da se poništi. Mutacija „snapshot do kraja loga umesto do `lastApplied`“ pada u testu `aFollowerNeverSnapshotsEntriesThatAreNotCommitted`.

### (b) Follower koji je dugo bio odsečen dobija snapshot

Follower C je bio odsečen. U međuvremenu je leader A napravio snapshot do 12 000 i obrisao svoj log do tog indeksa. C ima log samo do 7 000.

1. A šalje C heartbeat. `nextIndex[C]` je 7 001, a to je ispod A-ove osnove (12 000): tih zapisa više nema. Zato `sendAppendEntries` poziva `sendSnapshotChunk`.
2. A šalje prvi chunk: `offset = 0`, najviše 1 MiB, `done = false`. Dok ne stigne odgovor, ne šalje sledeći. Heartbeat ponovo šalje neodgovoreni chunk tek posle `electionTimeoutMax` (300 ms), da A ne bi zatrpao C istim podacima.
3. C (`onInstallSnapshot`) radi isto što i za `AppendEntries`: proveri term, resetuje izborni tajmer, zapamti leader-a. `SnapshotReceiver` prihvata chunk samo ako tačno nastavlja onaj koji se prima (isti indeks, term i offset). Odgovor nosi `next_offset`: odakle C želi nastavak. Pogrešan offset? C kaže koji želi, pa A nastavlja odatle.
4. Stiže poslednji chunk (`done = true`). C (`installSnapshot`):
   - **prvo sačuva snapshot** na disk;
   - ako ima zapis 12 000 sa istim termom kao snapshot, zadrži zapise posle njega (`compactUpTo`); inače obriše ceo log (`resetTo`) jer se razlikuje od leader-ovog;
   - vrati state machine iz snapshot-a; `commitIndex = lastApplied = 12 000`.
5. Odgovor `installed = true`. A postavlja `matchIndex[C] = 12 000` i `nextIndex[C] = 12 001`, pa nastavlja običnim `AppendEntries`.

Ako novi leader preuzme usred slanja, može da nastavi isti snapshot: isti indeks i term znače iste bajtove. Stanje do commit-ovanog indeksa je isto na svim čvorovima, a kodiranje je determinističko (ključevi su sortirani).

Mutacija „zadrži log posle snapshot-a bez provere terma“ pada u `aFollowerDeletesItsWholeLogIfItsEntryAtTheSnapshotIndexHasAnotherTerm`. Simulacija taj slučaj nije pogodila, pa je ovde unit test jedini koji ga hvata.

### (c) Group commit, i kako je doveo do check-quorum-a

**Group commit:**
1. Klijent šalje `Put`. `propose` ga ne upisuje odmah, nego ga doda u batch. Prvi predlog u batch-u zakaže `flushBatch` na Raft niti.
2. `flushBatch` se izvršava tek posle svih zadataka koji već čekaju na Raft niti. Svi predlozi koji su stigli u međuvremenu (na primer dok je prethodni `fsync` trajao) su u istom batch-u.
3. Ceo batch ide u `RaftLog.append(List)` sa **jednim** `fsync`-om, pa jednim `AppendEntries` po follower-u.
4. Klijent dobija odgovor kad je njegov zapis primenjen, kao i ranije. Jedina razlika: ako leader odstupi pre nego što je batch upisan, ti predlozi dobijaju `NotLeaderException` (sigurno nisu upisani), a ne „ishod nepoznat“.

**Kako je nađen check-quorum:**
1. Posle group commit-a je workload simulacija pala na seed-u 33. Nije pala provera ispravnosti (linearizabilnost i invarijante su bile u redu), nego provera „istorija nije prazna“: samo 36 uspešnih operacija, a traži se bar 50.
2. Group commit je pomerio vreme u simulaciji, pa je isti seed dobio drugačiji raspored kvarova: 9 od 10 kvarova je ostavilo leader-a u manjinskoj particiji.
3. Takav leader nije znao da je odsečen. Ostajao je leader dok ne čuje noviji term, a klijenti su mu slali zahteve i čekali po 1 s. Većina je u međuvremenu već imala novog leader-a.
4. Rešenje nije menjanje testa, nego Raft pravilo iz Ongarove disertacije (§6.2): **leader koji tokom `electionTimeoutMax` nije dobio odgovor od većine odstupa** (`heardFromMajority`). Zadržava term, pa ne pokreće izbore. Njegovi klijenti dobijaju `NotLeader` i odlaze drugom čvoru.
5. Odstupanje je uvek bezbedno, pa se nijedan argument o ispravnosti ne menja. Bolja je samo dostupnost: na 200 workload seed-ova 22% više uspešnih operacija, a najgori seed je sa 36 porastao na 94.

---

## 4. Pet najvažnijih pravila/invarijanti i gde su u kodu

| # | Pravilo | Zašto | Gde |
|---|---|---|---|
| 1 | **Snapshot pokriva samo primenjene zapise.** | Primenjeno je commit-ovano, a commit-ovano se ne menja. Snapshot sa necommit-ovanim zapisom mogao bi da sadrži upis koji novi leader briše. | `raft/RaftNode.java:352` (`maybeTakeSnapshot` koristi `lastApplied`) |
| 2 | **Prvo snapshot na disk, pa skraćivanje loga** (i pri pravljenju i pri `InstallSnapshot`). | Pad između ta dva koraka mora da ostavi sve podatke: ili ceo log, ili snapshot plus ostatak loga. | `:385` (`onSnapshotSaved`), `:665` (`installSnapshot`) |
| 3 | **Follower zadržava log posle snapshot-a samo ako se term na indeksu snapshot-a poklapa.** | To je Log Matching: isti indeks i term znače isti log do tog mesta. Bez provere follower bi zadržao zapise koje je leader prepisao. | `:665`; `RaftLog.compactUpTo` (`log/RaftLog.java:323`) odbija pogrešan term |
| 4 | **Osnova loga uvek ima term commit-ovanog zapisa na tom indeksu.** | Provera konzistentnosti `AppendEntries` na osnovi koristi taj term. Pogrešan term bi tiho prihvatio pogrešan log. | `raft/AppendEntriesHandler.java` (baca grešku na neslaganje); invarijanta u `test:raft/SimulatedCluster.java` |
| 5 | **Leader bez odgovora većine 300 ms odstupa** (check-quorum). | Leader odsečen u manjini ne može ništa da commit-uje, a klijenti bi ga čekali. | `raft/RaftNode.java:920` |

Dodatno, simulacija posle svakog koraka proverava da je **svako vraćeno stanje** (posle restarta ili `InstallSnapshot`) jednako stanju koje se dobije kad se commit-ovani zapisi do tog indeksa primene na praznu mapu (`checkRestoredState`).

---

## 5. Šta testovi dokazuju, a šta NE

**Ukupno:** `./mvnw verify` daje 2768 testova, 0 grešaka (bilo je 2524 posle milestone-a 5). Plus `-Pchaos` (6 Docker rundi), `-Pk8s` (5 Kubernetes rundi) i `-Pbench` (merenja, ručno).

**Dokazuju:**
- **Snapshot-ovi ne gube podatke i ne kvare Raft**, ni pod kvarovima:
  - `ClusterSnapshotTest`: 120 simulacija (mirna i neprijateljska mreža, 15 seed-ova): odsečen follower se vraća preko `InstallSnapshot`, pali follower se restartuje iz snapshot-a, svrgnut leader sa necommit-ovanim zapisima je prepisan, svi čvorovi se restartuju i svaki potvrđen upis je tu. Prag 5–50 i chunk-ovi od 8–256 bajtova se biraju po seed-u.
  - `ClusterWorkloadTest`: svaki četvrti od 200 seed-ova radi sa snapshot-ovima, uz checker linearizabilnosti. U ručnom pokretanju od 40 seed-ova svih 10 takvih je imalo bar jedan `InstallSnapshot`.
  - Docker chaos i Kubernetes testovi sada rade sa pragom 50 i proveravaju da je **svaka runda napravila snapshot**:
    - Docker, lokalno: **11 uzastopnih pokretanja, 66/66 rundi zeleno**. U pokretanju sa detaljnim izveštajem svaka runda je imala bar jedan `InstallSnapshot` (ukupno 13);
    - Kubernetes (kind), lokalno: **10 uzastopnih pokretanja, 50/50 rundi zeleno**. Period bez potvrđenog upisa je isti kao u milestone-u 5 (obrisan leader 0,33–0,70 s, svi podovi 4,4–5,1 s);
    - na CI-ju (Linux): **10 uzastopnih Docker pokretanja (60/60 rundi) i 10 uzastopnih Kubernetes pokretanja (50/50 rundi), sve zeleno**. U **svakoj** od 60 Docker rundi bio je bar jedan `InstallSnapshot`. Na Kubernetes-u: obrisan leader 0,25–0,68 s bez potvrđenog upisa, svi podovi obrisani 2,9–3,4 s.
- **Group commit radi jedan `fsync` po batch-u** (test broji `fsync`-ove: 5 predloga, 1 `fsync`) i ne menja ono što klijenti vide.
- **Testovi hvataju greške** (mutacije, nisu commit-ovane):

  | Mutacija | Rezultat |
  |---|---|
  | Snapshot do kraja loga umesto do `lastApplied` | `aFollowerNeverSnapshotsEntriesThatAreNotCommitted` pada |
  | Follower zadržava log posle snapshot-a bez provere terma | `aFollowerDeletesItsWholeLog…` pada (simulacija ne) |
  | Chunk ne resetuje izborni tajmer | `snapshotChunksResetTheElectionTimer` pada |
  | Bez check-quorum-a | 5 od 7 testova u `RaftNodeCheckQuorumTest` |

- **Merenja** (detalji u [BENCHMARKS.md](BENCHMARKS.md)): group commit daje oko 8× upisa/s na 1 čvoru (158 → 1 243) i oko 4× na 3 i 5 čvorova; failover ima medijanu 511 ms (najgori od 20: 681 ms). Merenje je ponovljeno četiri puta celo i jednom delimično; odnosi važe u svakom.

**NE dokazuju:**
- **Apsolutne brojke.** Merenja su na Docker Desktop-u na Windows-u, gde `fsync` ide kroz virtuelnu mašinu, a svi čvorovi dele isti procesor. Brojke su relativne.
- **Uzrok neuspelih upisa u prva dva merenja.** U prva dva merenja je bilo 64, 63 i 32 neuspela upisa, pre nego što je alat beležio uzrok. U trećem, četvrtom i petom (kontrolnom, sa beleženjem uzroka) ih nije bilo. To je otvoreno navedeno u BENCHMARKS.md.
- **Zašto je prvi failover u merenju ponekad spor** (3,1 i 3,2 s u dva od četiri merenja, ostali 0,4–0,7 s). Nije dalje istraživano.
- **Snapshot-ove veće od memorije.** Ceo snapshot je u memoriji (i pri pravljenju i pri primanju). Za ključ-vrednost mapu koja ionako staje u memoriju to je u redu, ali ne bi bilo za bazu od nekoliko GB.
- **Ništa o promeni članstva** (dodavanje ili uklanjanje čvora); to i dalje nije podržano.

---

## 6. Poznata ograničenja (i šta bi bio sledeći korak)

- **Snapshot je u memoriji i kodira se u celini.** Za veliko stanje trebalo bi strimovati snapshot na disk i sa diska.
- **Follower sklapa chunk-ove u memoriji**, ne u `snapshot.tmp` kako je prvobitno planirano (odstupanje je zapisano u DESIGN-u).
- **ReadIndex nije grupisan:** svako čitanje pokreće svoj krug `AppendEntries`. Grupisanjem bi više čitanja delilo jedan krug.
- **Nema pravog pipelining-a** `AppendEntries`: leader šalje novi batch i pre odgovora na prethodni, ali svaki zahtev kreće od poslednjeg potvrđenog zapisa, pa ponavlja zapise koji su još na putu.
- **Nema leadership transfer-a ni promene članstva** (isto kao posle milestone-a 5).
- **Merenja su na jednoj mašini.** Za prave brojke trebalo bi pokrenuti čvorove na zasebnim Linux mašinama.

---

## 7. Osam pitanja za intervju (sa kratkim odgovorima)

1. **Zašto Raft treba snapshot-ove?**
   Bez njih log raste zauvek: disk se puni, restart traje sve duže (sve se ponovo primenjuje), a follower koji je dugo bio odsečen mora da dobije ceo log. Snapshot zamenjuje primenjeni deo loga stanjem mape u jednom trenutku.

2. **Zašto svaki čvor pravi snapshot sam, a leader ga ne šalje svima?**
   Svi čvorovi imaju isto commit-ovano stanje, pa svaki može sam da ga sačuva, bez mrežnog saobraćaja. Leader šalje snapshot samo follower-u kome trebaju zapisi koje je već obrisao. To je izbor iz Raft rada (§7).

3. **Zašto je redosled „snapshot pa skraćivanje“ bitan?**
   Pad može da se desi između bilo koja dva koraka. Snapshot pa skraćivanje: posle pada imamo ili ceo log ili snapshot plus ostatak, ništa nije izgubljeno. Obrnuto: skraćen log bez snapshot-a znači izgubljene podatke. Upis snapshot-a je atomski (tmp fajl, `fsync`, rename, `fsync` direktorijuma).

4. **Šta follower radi sa svojim logom kad primi snapshot?**
   Ako ima zapis na indeksu snapshot-a sa istim termom, po Log Matching-u je njegov log do tog mesta isti kao leader-ov, pa zadrži zapise posle. Inače mu se log razlikuje od leader-ovog i obriše ga celog. Ako je snapshot iza njegovog commit indeksa, samo kaže „imam već“.

5. **Kako radi group commit i zašto ne menja semantiku?**
   Predlozi koji stignu dok je Raft nit zauzeta (npr. dok `fsync` traje) upišu se zajedno, jednim `fsync`-om. Svaki predlog i dalje dobija sopstveni indeks i odgovor tek kad je primenjen. Klijent ne može da razlikuje da li je njegov zapis upisan sam ili u grupi.

6. **Zašto je group commit samo 4× na 3 čvora, a 8× na jednom?**
   Na 3 čvora svaki batch čeka i mrežni krug i `fsync` na follower-u, a tri JVM-a dele 6 procesora virtuelne mašine. Group commit smanjuje broj `fsync`-ova na leader-u, ali ne skraćuje taj put do follower-a.

7. **Šta je check-quorum i zašto si ga dodao?**
   Leader koji 300 ms nije čuo većinu odstupa. Bez toga leader odsečen u manjini ostaje leader dok ne čuje noviji term, a klijenti čekaju na njega. Simulacija je to otkrila kad je group commit pomerio vreme, pa je jedan seed dobio skoro samo takve kvarove. Odstupanje je uvek bezbedno, a dostupnost se popravila za 22%.

8. **Kako znaš da su merenja tačna?**
   Svaki broj u dokumentu potiče iz pokretanja čiji je sirovi izlaz u repo-u (`docs/benchmarks/`). Ceo benchmark je pušten četiri puta (plus jedno delimično), a odnosi se ponavljaju. Otvoreno sam naveo i ono što se nije ponovilo (neuspeli upisi u prva dva merenja), umesto da to izostavim. Alat ima svoje unit testove (percentili, izveštaj, klijent koji prati leader-a).

---

## 8. „Šta da proverim sam“

Sve komande se pokreću iz korena projekta (u Git Bash-u).

**1. Snapshot na jednom čvoru, ručno:**
```bash
./mvnw -q package -DskipTests
RAFTKV_SNAPSHOT_THRESHOLD=5 RAFTKV_DATA_DIR=/tmp/raftkv-s java -jar target/raftkv.jar &
for i in $(seq 1 12); do grpcurl -plaintext -d "{\"key\":\"k$i\",\"value\":\"MQ==\"}" localhost:50051 raftkv.v1.KeyValue/Put; done
ls -l /tmp/raftkv-s        # snapshot, raft-log (manji nego bez snapshot-a), raft-state
# ugasi proces, pokreni ga ponovo: u logu "restored Snapshot[...]", a Get vraća sve ključeve
```

**2. Simulacije sa snapshot-ovima:**
```bash
./mvnw test -Dtest='ClusterSnapshotTest,RaftNodeSnapshotTest'
```

**3. Merenja (Docker mora da radi, ~8 min):**
```bash
./mvnw verify -Pbench -Dtest=LatenciesTest -Dsurefire.failIfNoSpecifiedTests=false
cat target/benchmarks/results-*.md
```

**4. Group commit uključen i isključen, ručno:** pokreni klaster sa `RAFTKV_GROUP_COMMIT=false`, pa sa `true`, i uporedi `Put/s` u merenju (`-Dbench.nodes=1` skraćuje merenje na jedan čvor).

**5. Chaos testovi sa snapshot-ovima:**
```bash
./mvnw verify -Pchaos -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false
```
