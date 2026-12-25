# Milestone 3 (log replication), objašnjeno

Ovaj dokument objašnjava šta je urađeno u milestone-u 3, jednostavno i sa primerima. Detaljan dizajn (na engleskom) je u [DESIGN.md](DESIGN.md), sekcija 4. Brojevi linija (`fajl:linija`) važe za stanje koda u trenutku merge-a milestone-a 3. Putanje su skraćene: `raft/RaftNode.java` znači `src/main/java/io/github/ncitakovic/raftkv/raft/RaftNode.java`.

---

## 1. Šta milestone 3 radi (za nekog ko ne zna Raft)

1. Klijent šalje upis (`Put`, `Delete`) **leader-u**. Leader ga ne primenjuje odmah. Prvo ga doda na kraj svog **loga** (numerisana lista komandi, svaka sa termom u kom je nastala) i fsync-uje na disk.
2. Leader šalje nove zapise follower-ima (`AppendEntries`). Follower prihvata zapise samo ako se njegov log slaže sa leader-ovim tačno do mesta gde novi zapisi počinju. Ako se ne slaže, briše svoj neusaglašeni kraj i uzima leader-ov.
3. Kad zapis ima **većina** čvorova (2 od 3), on je **commit-ovan**: više nikad ne može da nestane. Tek tada ga leader primenjuje na mapu ključ → vrednost i odgovara klijentu. Svi čvorovi primenjuju iste komande istim redom.
4. **Čitanje** (`Get`) takođe ide preko leader-a (**ReadIndex**). Leader prvo proveri kod većine da je i dalje leader, pa tek onda čita. Tako čvor koji je odsečen i ne zna da je smenjen nikad ne vrati zastarele podatke.
5. Follower ne služi klijente. Odgovara `FAILED_PRECONDITION` i u metadata (`raftkv-leader-id`) kaže ko je leader. Ako leader padne dok upis čeka, klijent dobija `UNAVAILABLE` „outcome unknown“, a ne „nije upisano“, jer upis možda već jeste na većini i novi leader će ga završiti.

---

## 2. Mapa koda

| Klasa | Šta radi | Prima od | Šalje ka |
|---|---|---|---|
| `RaftKvServer` | Ulazna tačka. Uvek pravi Raft čvor; bez `RAFTKV_PEERS` je to klaster od jednog člana. Upozori na stari `raftkv.log` i ne dira ga. | `main` | `RaftNode`, `KeyValueService`, `RaftService` |
| `KeyValueService` | gRPC `Put`/`Get`/`Delete`: validacija, timeout od 5 s, prevođenje ishoda u status kodove | klijenti | `KvStore` |
| `KvStore` / `RaftKvStore` | Mali interfejs za klijentski API: `write` → `RaftNode.propose`, `read` → `RaftNode.readIndex` pa čitanje mape | `KeyValueService` | `RaftNode`, `KvStateMachine` |
| `RaftNode` | Srce: izbori (milestone 2) + replikacija, commit, primena, ReadIndex; sve na jednoj niti | `RaftService`, odgovori iz transporta, tajmeri, `propose`/`readIndex` | `RaftLog`, `StateMachine`, `RaftTransport`, `VoteHandler`, `AppendEntriesHandler` |
| `AppendEntriesHandler` | Pravila follower-a za `AppendEntries`: provera konzistentnosti, brisanje konfliktnog kraja, dopisivanje, commit | `RaftNode` | `RaftLog` |
| `RaftLog` | Raft log na disku: zaglavlje sa verzijom, CRC32 po zapisu, fsync, `truncateFrom`, oporavak posle pada | `RaftNode`, `AppendEntriesHandler` | disk (`raft-log`) |
| `LogEntry`, `Command` | Zapis (index, term, komanda); komande `PUT`, `DELETE`, `NOOP` | svi | — |
| `EntryCodec` | `LogEntry` ↔ protobuf `Entry` (bez indexa na žici) | `RaftNode`, `AppendEntriesHandler` | — |
| `StateMachine` / `KvStateMachine` | Primenjuje commit-ovane zapise redom, tačno jednom; mapa u memoriji | `RaftNode.applyCommitted` | — |
| `Applied`, `NotLeaderException`, `OutcomeUnknownException`, `LeaderNotReadyException` | Ishodi `propose`/`readIndex` | `RaftNode` | `KeyValueService` |
| `VoteHandler`, `PersistentState`, `Scheduler`, `ClusterConfig` | Iz milestone-a 2; `VoteHandler` sada poredi pravi term poslednjeg zapisa | — | — |

Uklonjeno: `DurableKvStore` i `WriteAheadLog` (put sa jednim čvorom iz milestone-a 1). Sada postoji samo jedan put upisa.

Test pomoćnici: `FakeScheduler` (lažni sat), `InMemoryTransport` (test sam odgovara umesto peer-ova), `SimulatedCluster` (3 prava `RaftNode`-a sa pravim `RaftLog`-ovima na disku, simulirana mreža, invarijante posle svakog koraka).

---

## 3. Tri toka korak po korak

### (a) Upis: klijent → leader → većina → odgovor

Primer: leader je `a` u termu 2, log mu ima zapise 1–4, i `b` i `c` su ažurni. Klijent šalje `Put x=1`.

1. `KeyValueService.put` proveri ključ i vrednost, pa pozove `RaftKvStore.write` → `RaftNode.propose` (`raft/RaftNode.java:296`) i uključi tajmer od 5 s (`server/KeyValueService.java:131`).
2. Na Raft niti: `a` je leader, pa `raftLog.append(2, PUT x=1)` upiše zapis 5 i fsync-uje ga. Future se zapamti u `pending` pod indeksom 5.
3. `sendAppendEntries` (`raft/RaftNode.java:600`) šalje `b`-u i `c`-u: `prev_log_index=4, prev_log_term=2, entries=[5], leader_commit=4`.
4. `b`: `AppendEntriesHandler.handle` (`raft/AppendEntriesHandler.java:64`) proveri da ima zapis 4 sa termom 2, upiše 5 (fsync) i odgovori `success, match_index=5`.
5. `a` u `onAppendEntriesResponse` (`raft/RaftNode.java:619`) podigne `matchIndex[b]` na 5. Zatim `advanceCommitIndex` (`raft/RaftNode.java:672`) broji: `a` i `b` imaju 5, to je većina, a zapis 5 je iz **tekućeg** terma. Zato `commitIndex = 5`.
6. `applyCommitted` (`raft/RaftNode.java:696`) primeni zapis 5 na `KvStateMachine` i završi future: `Applied(5, existed=false)`. Klijent dobija `{index: 5}`.
7. Sledeći heartbeat nosi `leader_commit=5`, pa i `b` i `c` primene zapis 5.

Ako `c` kasni, odgovor `c`-a ne treba: dovoljni su `a` i `b`.

Jedan zahtev nosi najviše 64 zapisa i najviše 1 MiB zapisa (jedan veći zapis ide sam). Vrednost sme da bude 1 MiB, a gRPC odbija poruke veće od 4 MiB. Bez ograničenja u bajtovima follower koji zaostane za nekoliko velikih upisa odbijao bi svaki zahtev i nikad ne bi sustigao leader-a. To je naknadno nađeno i ispravljeno (test `largeEntriesAreSplitSoThatEveryRequestFitsInAGrpcMessage`).

**Velike vrednosti na sporoj mreži** (dodato posle milestone-a 6). Zahtev veći od 64 KiB ima rok od 2 s umesto 100 ms. Dok je na putu, leader ne šalje iste zapise ponovo, nego šalje heartbeat-e bez zapisa. Sam duži rok nije pomogao: kopije sa svakim heartbeat-om su zagušile vezu. Merenje na 40 Mbit/s: ranije 0 od 3 upisa od 1 MiB, sada 3 od 3. Na 10 Mbit/s i dalje ne radi. Detalji: DESIGN §7.7.

### (b) Leader padne, follower sa zaostalim (pogrešnim) krajem loga

Primer: `a` je leader u termu 2. Upisao je zapis 6 (term 2) samo kod sebe, a onda je odsečen. `b` i `c` biraju `b` za leader-a terma 3. `b` upiše NOOP na 6 (term 3) i zapise 7 i 8.

1. Mreža se spoji. `a` vidi veći term i postaje follower. `b` mu šalje `prev_log_index=7, prev_log_term=3`.
2. `a` nema zapis 7, pa odbije sa `conflict_index=7` (kraj njegovog loga + 1; `raft/AppendEntriesHandler.java:73`–`75`).
3. `b` pomeri `nextIndex[a]` na `max(matchIndex+1, min(7, last+1))` (`raft/RaftNode.java:658`) i pošalje `prev_log_index=6, prev_log_term=3`.
4. `a` ima zapis 6, ali sa termom 2 ≠ 3, pa odbije sa `conflict_index` = prvi index njegovog terma 2 na toj poziciji.
5. `b` šalje od te tačke. `a` nađe konflikt na zapisu 6 (term 2 ≠ 3) i obriše 6 i sve posle njega `truncateFrom(6)` (`raft/AppendEntriesHandler.java:93`, fsync). Onda dopiše 6–8 od `b`.
6. Zapis 6 iz terma 2 nikad nije bio commit-ovan (bio je samo kod `a`), pa ga je bezbedno obrisati. Njegov klijent je dobio „outcome unknown“, a ne „upisano“. Kad bi brisanje dirnulo commit-ovan zapis, `AppendEntriesHandler` baca izuzetak (`raft/AppendEntriesHandler.java:90`) i čvor se zaustavi, umesto da izgubi potvrđen upis.

### (c) Čitanje posle promene leader-a (ReadIndex)

Primer: `a` je bio leader i potvrdio `x=2` na indeksu 8, pa pao. `c` postaje leader terma 4.

1. Klijent šalje `Get x` na `c`. `RaftKvStore.read` → `RaftNode.readIndex()` (`raft/RaftNode.java:231`).
2. `c` je upravo izabran. Njegov NOOP (index 9, term 4) još nije commit-ovan, pa `c` još ne zna dokle je stigao commit. Zato `raft/RaftNode.java:241` vraća `LeaderNotReadyException` → `UNAVAILABLE`, i klijent ponovi.
3. Posle par milisekundi NOOP je na većini. `commitIndex = 9`, a to obuhvata i `x=2` na 8, jer je u logu pre NOOP-a.
4. Novi `Get`: `readIndex = 9`. `c` zapamti `PendingRead(9, afterSeq)`, gde je `afterSeq` redni broj poslednjeg poslatog AppendEntries-a, i odmah pošalje rundu AppendEntries-a.
5. Odgovor `b`-a na zahtev sa brojem većim od `afterSeq` upiše se u `answeredSeq` (`raft/RaftNode.java:641`). `confirmReads` (`raft/RaftNode.java:257`) broji `c` + `b` = većina. Kako je i `lastApplied ≥ 9`, future se završava, a `RaftKvStore` čita `x=2`.
6. Da je `c` u međuvremenu bio odsečen i smenjen, ne bi dobio odgovore većine u svom termu. Čitanje bi čekalo i, kad sazna za veći term, palo sa `NotLeaderException` (`raft/RaftNode.java:449`). Nikad ne bi vratilo staru vrednost.

---

## 4. Pet najvažnijih pravila/invarijanti i gde su u kodu

| # | Pravilo | Zašto | Gde |
|---|---|---|---|
| 1 | **Provera konzistentnosti + brisanje samo na pravom konfliktu.** Follower prihvata zapise samo ako ima `(prev_log_index, prev_log_term)`. Briše svoj kraj samo kad zapis na istom indexu ima drugi term. | Daje **Log Matching**: isti (index, term) znači isti log do tu. Zakasneli ili ponovljeni zahtev ne sme da obriše ništa. | `raft/AppendEntriesHandler.java:73`–`79` (provera), `83`–`97` (preskakanje istih, brisanje na konfliktu) |
| 2 | **Leader broji repliku samo za zapise iz svog terma** (Figure 8). Stariji zapisi postaju commit-ovani samo kao prefiks novog. | Stari zapis može biti na većini, a ipak prepisan, ako pobedi čvor sa novijim poslednjim termom. | `raft/RaftNode.java:678` (`break` na prvom zapisu iz starijeg terma) |
| 3 | **Novi leader odmah upiše NOOP iz svog terma.** | Bez toga ne bi mogao da commit-uje zapise prethodnika (pravilo 2), niti da zna commit index za čitanja. | `raft/RaftNode.java:536` |
| 4 | **Odgovor klijentu tek posle commit-a i primene; povlačenje leader-a = „outcome unknown“.** | Potvrđen upis je na većini, pa ga svaki budući leader ima (Leader Completeness). Neodgovoren upis možda jeste na većini. | `raft/RaftNode.java:696` (primena i završetak future-a), `448` (povlačenje), `server/KeyValueService.java:145`–`165` (status kodovi) |
| 5 | **ReadIndex:** čita samo leader koji je commit-ovao zapis svog terma i koga je većina potvrdila **posle** dolaska čitanja. | Odsečen bivši leader ne sme da vrati zastarelu vrednost. Odgovor na stari heartbeat ništa ne dokazuje. | `raft/RaftNode.java:241` (NOOP uslov), `641` (`answeredSeq`), `257`–`272` (`confirmReads`) |

Dodatno:
- **`matchIndex` follower-a je `prev + broj zapisa`, ne kraj njegovog loga.** Iza toga mogu stajati ostaci bivšeg leader-a (`raft/AppendEntriesHandler.java:102`).
- **Commit follower-a nikad ne opada** (`raft/AppendEntriesHandler.java:103`).
- **`matchIndex` na leader-u samo raste,** pa zakasneli odgovor ne smeta (`raft/RaftNode.java:648`).
- **Glas dobija samo kandidat sa bar onoliko ažurnim logom,** sada sa pravim termom poslednjeg zapisa (`raft/VoteHandler.java:131`).

---

## 5. Šta testovi dokazuju, a šta NE

**Ukupno:** `./mvnw verify` → 958 testova, 0 grešaka.

**Dokazuju:**
- **Log na disku** (`RaftLogTest`, 20):
  - restart posle truncate-a;
  - pocepan ili oštećen poslednji zapis se odseče;
  - pad između truncate-a i append-a;
  - pogrešan magic, nepoznata verzija, rupa u indexima ili term koji opada → fajl se ne otvara i ostaje netaknut.
- **Pravila follower-a** (`AppendEntriesHandlerTest`, 16): svako pravilo posebno; zakasneo ili ponovljen zahtev ne briše ništa; nikad se ne briše commit-ovan zapis.
- **Leader jednog čvora** (`RaftNodeReplicationTest`, 25), na lažnom satu:
  - NOOP;
  - commit tek na većini;
  - Figure 8 na nivou jedinice;
  - zakasneli i stari odgovori;
  - sustizanje preko `conflict_index`;
  - povlačenje → „outcome unknown“;
  - restart obnavlja stanje;
  - ReadIndex (8 testova): nema čitanja pre NOOP commit-a; potvrda tek od nove runde; odgovori na stare zahteve se ne računaju; neuspesi na follower-u, posle povlačenja i posle zaustavljanja.
- **Klaster** (`ClusterReplicationTest`): 9 scenarija × 50 seed-ova (450 pokretanja):
  - 20 upisa;
  - povlačenje posle replikacije na većinu (plan B);
  - odsečen leader sa divergentnim krajem;
  - leader u manjini;
  - pad i restart follower-a;
  - pad leader-a sa necommit-ovanim upisima;
  - Figure 8;
  - čitanje na sledećem leader-u;
  - smenjen leader nikad ne vraća staro čitanje.

  Posle **svakog** taska proverava se osam stvari: Election Safety, term ne opada, Log Matching, commit-ovan zapis se ne menja, State Machine Safety, potvrđen upis je commit-ovan, Leader Completeness, linearizovana čitanja.
- **Testovi stvarno hvataju greške** (mutacije, nisu commit-ovane):
  - bez pravila „tekući term“: Figure 8 pada 50/50;
  - bez brisanja konfliktnog kraja: 150/350 pada, divergentni kraj 50/50 sa „Log Matching broken“;
  - čitanje pre NOOP commit-a: 44/50;
  - čitanje bez runde potvrde: 50/50;
  - brojanje starih odgovora: hvata ga samo unit test.
- **Klijentski API** (`KeyValueServiceTest`, 14): svaki status kod posebno, timeout, i da `INTERNAL` ne otkriva detalje.
- **Ceo server sa jednim čvorom** (`RaftKvServerTest`, 4): preko pravog gRPC-a; podaci preživljavaju restart; stari `raftkv.log` ostaje netaknut.
- **Ručno u Docker-u, 3 od 3 puta:**
  - upis na leader-a;
  - follower vraća `FAILED_PRECONDITION` + `raftkv-leader-id`;
  - `docker stop` leader-a → novi leader čita upis;
  - stari leader se vrati i pokazuje na novog;
  - posle gašenja drugog leader-a, stari leader (sada leader) čita i upis napravljen dok ga nije bilo.
- **Merenje (plan C):** 1000 `Put`-ova u nizu, 3 puta. 0 grešaka, ~52 upisa/s, p50 ≈ 17,5 ms, p99 ≈ 37 ms, max ≈ 390 ms (prvi poziv). **Nijedan novi „became CANDIDATE“**: sve promene uloga su iz izbora na startu, term ostaje 1. fsync na Raft niti zasad ne izaziva izbore.

**NE dokazuju:**
- **Formalnu ispravnost.** Simulacija pokriva mnogo slučajnih redosleda, ali ne sve (nije TLA+ ni model checking).
- **Pravu mrežu.** Simulacija nema dupliranje, preuređivanje duže od 10 ms ni particije usred jednog paketa. Jepsen-stil testovi su milestone 4.
- **Upis bez duplikata.** Klijent koji posle „outcome unknown“ ponovi upis može ga primeniti dvaput. Nema test, jer nije rešeno (§6).
- **Ponašanje pod pravim opterećenjem.** Merenje je jedan klijent, upisi u nizu, na jednom računaru (Docker Desktop). Paralelni klijenti, spor disk i veliki upisi nisu mereni.
- **Kvar diska usred upisa** na pravom fajl sistemu. Testirano je samo da se oštećen kraj odseče i da čvor uradi fail-stop kad upis ne uspe.
- **Više od 3 čvora** u klaster testovima.

---

## 6. Poznata ograničenja i šta dolazi u milestone 4

**Ograničenja danas:**
- **Duplikati pri ponavljanju:** posle „outcome unknown“ ili timeout-a, ponovljen `Put` se može primeniti dvaput. Rešenje: ID klijenta + redni broj, deduplikacija u state machine-u.
- **Leader hint je samo ID čvora** (`a`), ne adresa na koju klijent može da se poveže. Rešenje: `RAFTKV_ADVERTISED_ADDRESS`.
- **Ceo log je u memoriji i raste zauvek;** restart ponovo primenjuje sve od indexa 1. Rešenje: snapshot-ovi (milestone 6).
- **fsync na Raft niti:** svaki upis je jedan fsync na niti koja šalje i heartbeat-ove. Na merenju nije izazvalo izbore, ali propusna moć je ~52 upisa/s za jednog klijenta. Rešenje: group commit i fsync van Raft niti (milestone 6).
- **Prvi upis ima index 2,** jer je na indexu 1 NOOP prvog leader-a. U milestone-u 1 je bio 1.
- **Fiksan sastav klastera.**
- **Windows:** Hyper-V ponekad rezerviše opseg portova (npr. 50060–50159), pa `docker compose` ne može da objavi port 50061. Tada se portovi menjaju u compose fajlu (README).

**Milestone 4 (testiranje pod kvarovima):**
- Pravi kvarovi u Docker klasteru: gašenje, pauza, mrežne particije (npr. `tc`/`iptables`), sat koji skače.
- Istorija klijentskih operacija proverena na linearizabilnost (Jepsen/Knossos stil).
- Merenje vremena oporavka i dostupnosti tokom kvara.

---

## 7. Osam pitanja za intervju (sa kratkim odgovorima)

1. **Kada je upis bezbedan za potvrdu klijentu?**
   Kad je commit-ovan: na većini čvorova, a leader ga commit-uje tek ako je iz njegovog tekućeg terma. Svaki budući leader mora dobiti glas nekog iz te većine, a glas se daje samo kandidatu sa bar onoliko ažurnim logom. Zato novi leader ima zapis. Simulacija to proverava posle svakog koraka („acknowledged writes are committed“ + Leader Completeness).

2. **Šta je Figure 8 i kako si ga testirao?**
   Zapis iz starog terma može biti na većini, pa ipak biti prepisan, ako pobedi čvor sa novijim poslednjim termom. Zato leader broji replike samo za zapise svog terma (`raft/RaftNode.java:678`). Test forsira tačan redosled: vraćeni stari leader kopira >64 stara zapisa na većinu, pa mu se blokiraju sledeći zahtevi. Bez pravila test pada 50/50 sa „Leader … lacks committed entry“.

3. **Zašto follower briše deo loga, i kako znaš da nikad ne briše potvrđeno?**
   Neusaglašeni kraj su zapisi bivšeg leader-a koji nikad nisu bili commit-ovani. Leader-ov log je merodavan. Briše se samo na konfliktu termova, nikad zbog zakasnelog zahteva. Ako bi brisanje dirnulo nešto do commit indexa, handler baca izuzetak i čvor staje. Mutacija „bez brisanja“ pada 150/350 sa „Log Matching broken“.

4. **Zašto „outcome unknown“, a ne „upis nije uspeo“?**
   Leader se može povući posle replikacije na većinu, a pre odgovora. Tada će novi leader commit-ovati zapis. Da klijent dobije „nije uspelo“ i odustane, podatak bi se ipak pojavio. Test `leaderThatStepsDownAfterAMajorityHasTheWriteLeavesItToTheNextLeader` to pokazuje na 50 seed-ova.

5. **Kako čitaš linearizovano bez upisa u log?**
   ReadIndex: zapamti `commitIndex`, potvrdi liderstvo kod većine rundom AppendEntries-a poslatom **posle** dolaska čitanja, sačekaj da je to primenjeno, pa čitaj. Uz to: tek kad je commit-ovan zapis svog terma (NOOP). Bez runde potvrde odsečen bivši leader vrati staru vrednost (mutacija pada 50/50).

6. **Zašto novi leader ne služi čitanja pre svog NOOP-a?**
   Ne zna da li ima commit-ovanih zapisa preko svog `commitIndex`-a. Prethodni leader je možda potvrdio upis koji je ovaj dobio, ali još ne zna da je commit-ovan. Čitanje bi tada promašilo potvrđen upis. Mutacija pada 44/50 sa „read index … below the acknowledged write“.

7. **Kako testiraš distribuirani algoritam bez sleep-ova i bez flaky testova?**
   Sve vreme ide kroz `Scheduler`. U testovima je to lažni sat, a mreža je simulirana sa kašnjenjem 1–10 ms iz seed-ovanog RNG-a. Isti seed daje isti redosled, pa se svaki pad ponovi tačno. Invarijante se proveravaju posle svakog taska, ne samo na kraju. Plus JUnit timeout od 60 s, da bug koji nikad ne završi future obori test umesto da zaglavi build.

8. **Gde bi ovaj sistem prvi pukao pod opterećenjem?**
   Na fsync-u: jedan fsync po upisu na Raft niti. Izmereno je ~52 upisa/s za jednog klijenta i nijedni izbori na 1000 upisa, ali sa sporijim diskom heartbeat može da zakasni. Zatim memorija, jer je ceo log u RAM-u. Rešenja: group commit (jedan fsync za više upisa), fsync van Raft niti, snapshot-ovi.

---

## 8. „Šta da proverim sam“

Brojevi testova i linija ispod važe za kraj milestone-a 3. Kasniji milestone-i su dodali testove i pomerili linije, pa su brojevi danas veći; za mutacije traži navedeni tekst koda, ne broj linije.

Sve komande se pokreću iz korena projekta (u Git Bash-u; na Windows-u umesto `./mvnw` može `mvnw.cmd`).

**1. Svi testovi:**
```bash
./mvnw verify
```
Na kraju treba da piše:
```
[INFO] Tests run: 958, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```
(Linije `ERROR ... could not persist its Raft state` i `found its Raft state inconsistent` su očekivane: to su testovi za fail-stop.)

**2. Samo simulacija replikacije (450 pokretanja, ~1,5 min):**
```bash
./mvnw test -Dtest=ClusterReplicationTest
```
Očekivano: `Tests run: 450, Failures: 0, Errors: 0`.

**3. Da li testovi hvataju Figure 8** (samo na čistom radnom stablu!):
U `src/main/java/io/github/ncitakovic/raftkv/raft/RaftNode.java` na liniji 678 promeni `if (raftLog.termAt(n) != term) {` u `if (false) {`, pa pokreni:
```bash
./mvnw test -Dtest='ClusterReplicationTest#entriesOfAnEarlierTerm*'
```
Očekivano: 50 padova sa `Leader ... lacks committed entry`. Vrati izmenu:
```bash
git checkout -- src/main/java/io/github/ncitakovic/raftkv/raft/RaftNode.java
```

**4. Da li testovi hvataju zastarelo čitanje:**
Na liniji 261 istog fajla promeni `int confirmed = 1;` u `int confirmed = majority;`, a na liniji 247 `if (peerIds.isEmpty()) {` u `if (true) {`. Pokreni:
```bash
./mvnw test -Dtest='ClusterReplicationTest#deposedLeader*'
```
Očekivano: 50 padova sa `Read not linearizable`. Vrati izmenu kao u koraku 3.

**5. Pravi klaster u Docker-u:**
```bash
docker compose -f docker-compose.cluster.yml up --build -d
docker compose -f docker-compose.cluster.yml logs | grep "became LEADER"
```
Recimo da je leader `a` (port 50051). Upis, pa čitanje sa follower-a `b` (port 50061):
```bash
grpcurl -plaintext -d '{"key":"x","value":"MQ=="}' localhost:50051 raftkv.v1.KeyValue/Put
grpcurl -plaintext -v -d '{"key":"x"}' localhost:50061 raftkv.v1.KeyValue/Get
```
Očekivano: `{"index": "2"}`, pa kod `b`: `Code: FailedPrecondition` i u trailer-ima `raftkv-leader-id: a`. (`MQ==` je base64 za `1`.)

**6. Ugasi leader-a i čitaj sa novog:**
```bash
docker stop raftkv-a
docker compose -f docker-compose.cluster.yml logs | grep "became LEADER" | tail -1
grpcurl -plaintext -d '{"key":"x"}' localhost:50061 raftkv.v1.KeyValue/Get   # ako je b novi leader
```
Očekivano: `"value": "MQ=="`.

**7. Vrati starog leader-a i počisti:**
```bash
docker start raftkv-a
grpcurl -plaintext -v -d '{"key":"x"}' localhost:50051 raftkv.v1.KeyValue/Get   # FailedPrecondition, raftkv-leader-id: b
docker compose -f docker-compose.cluster.yml down -v
```
Ako `up` javi `ports are not available ... 50061`, Windows je rezervisao taj opseg (`netsh int ipv4 show excludedportrange protocol=tcp`). Promeni host portove u compose fajlu, npr. na 55051/55061/55071.
