# Milestone 4 (testiranje pod kvarovima), objašnjeno

Ovaj dokument objašnjava šta je urađeno u milestone-u 4, jednostavno i sa primerima. Detaljan dizajn (na engleskom) je u [DESIGN.md](DESIGN.md), sekcija 5. Brojevi linija (`fajl:linija`) važe za stanje koda u trenutku merge-a milestone-a 4. Putanje su skraćene:
- `raft/RaftNode.java` znači `src/main/java/io/github/ncitakovic/raftkv/raft/RaftNode.java`;
- `test:` ispred putanje znači `src/test/java/io/github/ncitakovic/raftkv/...`.

---

## 1. Šta milestone 4 radi (za nekog ko ne zna Raft)

Milestone 4 ne dodaje nijednu novu funkciju za korisnika. Proizvodni kod (`src/main`) se skoro ne menja, a sve što je novo je u testovima. Cilj je da pokažemo dve stvari, i to pod kvarovima, ne samo kad sve radi:

- **Potvrđen upis se nikad ne gubi.**
- **Svaka istorija klijentskih operacija je linearizabilna.** Klijenti vide sistem kao da postoji jedna kopija podataka i kao da svaka operacija deluje u jednom trenutku, negde između slanja zahteva i stizanja odgovora.

Tri sloja:

1. **Neprijateljska simulirana mreža.**
   - U deterministički simuliranom klasteru (lažni sat, isti seed daje isto ponašanje) 5% poruka kasni 200–2000 ms. To je duže od isteka izbora, pa poruke stižu i van redosleda.
   - 5% zahteva stigne dvaput.
   - Svi stari scenariji iz milestone-a 2 i 3 se vrte i na mirnoj i na neprijateljskoj mreži.
2. **Provera linearizabilnosti (checker).**
   - Zapisujemo svaku klijentsku operaciju: kada je poslata, kada je stigao odgovor i šta je odgovor bio.
   - Program zatim traži redosled operacija koji objašnjava sve što su klijenti videli. Ako takav redosled ne postoji, sistem je negde slagao.
   - Isti checker proverava i simulaciju i pravi klaster.
3. **Pravi klaster u Docker-u pod pravim kvarovima.**
   - Tri kontejnera. U svakoj rundi jedan čvor dobije kvar: ubijemo ga (`docker kill`), zamrznemo ga (`docker pause`) ili ga odsečemo od ostalih čvorova.
   - Kvar pogađa leader-a ili nasumičan čvor.
   - Za to vreme klijenti preko pravog gRPC-a pišu i čitaju, a na kraju checker proverava istoriju.

Najvažnije pravilo za ishod: kad server kaže „outcome unknown“ ili klijentu istekne rok, operacija ostaje **otvorena**. Možda se desila, a možda nije, i checker sme da izabere bilo šta. Sigurno neuspele su samo operacije koje nikad nisu ušle u Raft log:
- `FAILED_PRECONDITION` od follower-a;
- `INVALID_ARGUMENT` (loš ulaz).

---

## 2. Mapa koda

Proizvodni kod se u milestone-u 4 menja samo u komentarima. Novi delovi su u testovima:

| Klasa | Šta radi | Koristi je |
|---|---|---|
| `test:raft/SimulatedCluster` | Simulirani klaster. Dobio je mrežne profile `CALM` (1–10 ms) i `HOSTILE` (duga kašnjenja, preuređivanje, duplikati), `holdResponses` (zadrži odgovore pa ih pusti tačno kad test kaže) i `store(id)` (klijentski API jednog čvora) | svi `Cluster*Test` |
| `test:history/History` | Zapis istorije. Pre zahteva `invokeRead/invokeWrite`, posle odgovora `ok`/`read`/`fail`/`unknown`. Svaki događaj dobija redni broj iz jednog brojača, pa se redosled ne oslanja na satove. Odbija vrednost upisa koja je već korišćena. | checker, klijenti |
| `test:history/Operation` | Jedna operacija: klijent, vrsta, ključ, vrednost, poziv, povratak, ishod (`OK`, `FAIL`, `OPEN`) | checker |
| `test:history/LinearizabilityChecker` | Wing–Gong pretraga sa memoizacijom (Lowe/Knossos), posebno za svaki ključ. Najviše 100 operacija i 5 miliona konfiguracija po ključu. | svi testovi sa istorijom |
| `test:raft/ClusterHistoryTest` | Prvi test sa istorijom: pisac i tri čitača oko odsečenog leader-a (2 × 50 pokretanja) | — |
| `test:raft/ClusterWorkloadTest` | 4 klijenta, 8 ključeva, 6 s simuliranog vremena, nemesis (pad, restart, izolacija leader-a, particija, neprimećena zamena leader-a, lečenje), 200 seed-ova. Statistika istorije i granica „vacuous history“ (najmanje 50 uspešnih operacija). | — |
| `test:chaos/ChaosClient` | Test klijent preko pravog gRPC-a. Prati `raftkv-leader-id`, ponavlja pokušaje i zapisuje svaki pokušaj u istoriju. `pinned(...)` pravi klijenta koji uvek ostaje na jednom čvoru. | Docker test |
| `test:chaos/DockerCluster` | Testcontainers: 3 kontejnera iz `target/raftkv.jar`. Klijenti ih vide preko bridge mreže, a čvorovi međusobno pričaju preko posebne, **interne** Raft mreže. Ima kill/restart, pause/unpause, disconnect/reconnect i čitanje `raft-log` fajlova iz kontejnera. | `DockerChaosIT` |
| `test:chaos/DockerChaosIT` | 6 rundi: {kill, pause, odsecanje} × {leader, nasumičan čvor}. Pokreće se sa `./mvnw verify -Pchaos` i u CI job-u `chaos`. | — |

Izmene u `src/main`:
- komentar kod brojanja glasova (`raft/RaftNode.java:743`–`745`);
- komentari uz brojanje potvrda za čitanje.

Ponašanje se nije promenilo.

---

## 3. Tri toka korak po korak

### (a) Neprijateljska mreža: leader u manjini ne sme da služi čitanje

Scenario `leaderWithAMinorityThatStillAnswersCannotServeReads` (`test:raft/ClusterReplicationTest.java:572`): 5 čvorova, `a` je leader terma 2, a `x=1` je commit-ovan.

1. Mreža se podeli na `{a, b}` i `{c, d, e}`. `a` i dalje misli da je leader, a `b` mu i dalje odgovara.
2. `c`, `d` i `e` izaberu `c` za leader-a terma 3, i `c` potvrdi upis `x=2`.
3. Klijent šalje `Get x` na `a`. `RaftNode.readIndex` (`raft/RaftNode.java:231`) zapamti `PendingRead(commitIndex, afterSeq)`. `afterSeq` je redni broj poslednjeg AppendEntries-a poslatog **pre** dolaska čitanja.
4. `a` u `answeredSeq` (`raft/RaftNode.java:641`) ima zapisane odgovore svih četiri peer-a. Odgovori `c`-a, `d`-a i `e`-a su na heartbeat-ove poslate **pre** podele, pa im je redni broj manji od `afterSeq`. `b` i dalje odgovara na nove heartbeat-ove.
5. `confirmReads` (`raft/RaftNode.java:257`–`271`) broji peer-a samo ako je odgovorio na zahtev poslat posle čitanja: `answeredSeq > afterSeq`, linija 263. Takav odgovor ima samo `b`, pa `a` ima 2 od 5 potvrda. Čitanje čeka i, kad se mreža spoji, pada sa `NotLeaderException`. Nikad ne vrati `x=1`.
6. Mutacija „računaj i odgovore na zahteve poslate pre čitanja“ bi ovde dala 5 od 5 potvrda i zastarelo čitanje. Scenario je pada 50/50 na obe mreže. Na neprijateljskoj mreži postoji i drugi scenario, `lateAnswerFromBeforeTheReadDoesNotConfirmIt`, u kome stari odgovor stigne zaista kasno, posle dolaska čitanja. U milestone-u 3 ovu mutaciju je hvatao samo unit test. Zahtev iz plana je bio da je uhvati i simulacija, i sada je hvata.

### (b) Kako checker nalazi grešku u istoriji

Stvaran primer iz Docker runde DISCONNECT-LEADER sa mutacijom „Get se služi lokalno“ (ključ `k3`, vreme u ms od početka runde):

```
#6  c0 read  k3 -> (absent)  OK  t 45..47
#13 c1 write k3 = c1-3       OK  t 118..135
#19 c3 read  k3 -> (absent)  OK  t 170..172
#31 c2 read  k3 -> c1-3      OK  t 351..353
```

1. `LinearizabilityChecker` grupiše operacije po ključu. Linearizabilnost je kompoziciona, pa se svaki ključ proverava zasebno.
2. Pretraga ide u dubinu. Sledeća operacija mora biti pozvana pre nego što se vratila bilo koja operacija koja još čeka. Čitanje mora da vrati trenutnu vrednost.
3. Redosled `#6` (absent), pa `#13` (upis `c1-3`) je moguć. Posle toga `#19` mora da ide pre `#31`, jer se `#19` vratio pre nego što je `#31` pozvan. Ali `#19` je počeo (170) **posle** potvrde upisa (135) i ipak čita „absent“. To nije moguće ni u jednom redosledu.
4. Checker javlja ključ, najduži ispravan redosled koji je našao, i operacije koje ne mogu da ga nastave. To je tačno ispis iznad.
5. Konfiguracija (koje operacije su završene + trenutna vrednost) se istražuje samo jednom (memoizacija). Zato i 100 operacija po ključu prolazi za milisekunde.
6. Otvoren upis koji niko nije pročitao checker odmah izbaci. Otvoren upis koji je neko pročitao može da „deluje“ bilo kad posle svog poziva, ali ne pre poziva i ne dvaput.

### (c) Docker runda: odsečen leader

`DockerChaosIT`, runda DISCONNECT-LEADER (`test:chaos/DockerChaosIT.java`):

1. Pokrenu se 4 klijenta koji prate leader-a, plus po jedan **vezan čitač** za svaki čvor (linije 133–139). Vezan čitač uvek pita samo svoj čvor.
2. Posle 3 s test pita sve čvorove ko je leader (`DockerCluster.leader()`), pa ga skine sa Raft mreže (`DockerCluster.disconnect`). Klijenti ga i dalje vide preko bridge mreže, a test to i proverava gRPC health check-om. Raft mreža je interna da bi to uvek važilo (odeljak 5).
3. Ostala dva čvora ne čuju heartbeat-ove. Posle isteka izbora (150–300 ms) izaberu novog leader-a, koji upiše NOOP.
4. Klijenti koji prate leader-a čekaju na starom leader-u do svog roka od 2 s. Upis ili čitanje na odsečenom leader-u ne može da dobije većinu, pa ishod ostaje **otvoren**. Zatim pređu na sledeći čvor, dobiju `FAILED_PRECONDITION` sa imenom novog leader-a i nastave tamo. Zato je prozor bez potvrđenog upisa oko 2,1 s.
5. Vezan čitač starog leader-a i dalje šalje `Get` njemu. Sa ispravnim kodom ReadIndex ne dobija potvrdu većine, pa čitač dobija samo istek roka (otvoreno, bezopasno). Sa mutacijom vratio bi staru vrednost, i checker bi to uhvatio.
6. Posle 5 s čvor se vrati na mrežu. Vidi veći term i postaje follower. Svoj nepotvrđeni kraj loga obriše i uzme log novog leader-a.
7. Pre lečenja test proveri da je kvar zaista delovao: vođstvo je preuzeo drugi čvor.
8. Posle još 5 s test završava. Proverava četiri stvari:
   - checker na celoj istoriji;
   - da se svaki potvrđen upis i dalje čita (`assertAcknowledgedWritesReadable`, linija 256);
   - da ima bar 20 potvrđenih upisa;
   - da su `raft-log` fajlovi sva tri čvora identični (`assertLogsAgree`, linija 280; fajlovi se kopiraju iz kontejnera, `DockerCluster.java:225`).

---

## 4. Pet najvažnijih pravila/invarijanti i gde su u kodu

| # | Pravilo | Zašto | Gde |
|---|---|---|---|
| 1 | **Otvoreno nije neuspelo.** Sigurno neuspele su samo operacije sa `FAILED_PRECONDITION` od follower-a i `INVALID_ARGUMENT`. Sve ostalo (svaki `UNAVAILABLE`, istek roka, prekinuta veza) ostaje otvoreno. | Upis sa „outcome unknown“ može biti na većini i kasnije commit-ovan. Da ga zovemo neuspelim, checker bi odbio ispravne istorije. Da ga zovemo uspešnim, morao bi da deluje. | `test:chaos/ChaosClient.java:155`–`156`, `171`–`172`, `192`–`195`; `test:raft/ClusterWorkloadTest.java:313` |
| 2 | **Svaki pokušaj upisa piše novu, jedinstvenu vrednost.** | Čitanje tada tačno imenuje upis koji je video, pa checker ne mora da pogađa. Ponovljen pokušaj je posebna operacija. | `test:history/History.java:84` |
| 3 | **Potvrda čitanja broji peer-e, ne odgovore, i samo za zahteve poslate posle čitanja.** | Odgovor na stari heartbeat ne dokazuje da je čvor i dalje leader. Jedan peer koji odgovori triput nije većina. | `raft/RaftNode.java:124` (`answeredSeq` po peer-u), `263`, `641` |
| 4 | **Glasovi se broje kao skup peer-a.** | Danas je to „ekvivalentan mutant“: svaki peer dobija jedan RequestVote po termu, a gRPC poziv ima najviše jedan odgovor, pa brojač glasova radi isto. Komentar kaže da treba dodati test ako se ikad uvedu ponovljeni zahtevi u istoj rundi. | `raft/RaftNode.java:107`, `743`–`747` |
| 5 | **Odbrana u dubini za Figure 8.** Ako se ukloni pravilo „commit samo zapisa iz tekućeg terma“, klijenti i dalje ne vide grešku, jer ih štite još dva pravila. | Upisi iz ranijeg terma su klijentu već javljeni kao „outcome unknown“. Čitanje čeka NOOP novog leader-a. Grešku hvataju samo invarijante, a checker je vidi tek kad se ukloni i čekanje na NOOP (dvostruka mutacija). | `raft/RaftNode.java:678` (pravilo), `241` (čekanje na NOOP), `713` (`failPending`) |

Dodatno, u testovima:
- **Statistika istorije.** Run sa manje od 50 uspešnih operacija pada sa „vacuous history“ (`test:raft/ClusterWorkloadTest.java:138`). Run u kome skoro ništa nije uspelo ne dokazuje ništa.
- **Nova particija zamenjuje staru** (`test:raft/ClusterWorkloadTest.java:361`, `372`). Inače se particije gomilaju i klaster dugo nema većinu.
- **Test proverava i sam kvar:** posle kvara na leader-u vodi drugi čvor, a odsečen čvor i dalje odgovara klijentima (`test:chaos/DockerChaosIT.java:152`–`167`).
- **Kvar se meri od početka Docker poziva** (`test:chaos/DockerChaosIT.java:307`). Docker poziv traje do 0,7 s, a novi izbori za to vreme već počinju.

---

## 5. Šta testovi dokazuju, a šta NE

**Ukupno:** `./mvnw verify` → 2505 testova, 0 grešaka. Plus `./mvnw verify -Pchaos` → 6 Docker rundi.

**Dokazuju:**
- **Neprijateljska mreža ne nalazi narušenu invarijantu.** Testirani su izbori (8 scenarija × 2 mreže × 50 = 800 pokretanja) i replikacija (12 × 2 × 50 = 1200).
  - Pokvarila su se samo tri scenarija, i to oni koji zavise od tačnog vremena: split vote, Figure 8 i pad leader-a sa nepotvrđenim upisima.
  - Ispravljeni su tako što deo pripreme ide na mirnoj mreži. Sigurnost nije bila problem.
- **Checker radi** (`LinearizabilityCheckerTest`, 33 testa): ručno napisane ispravne i neispravne istorije, otvoreni upisi u svim varijantama, limiti i vremenska granica (20 ključeva × 100 operacija za manje od sekunde).
- **Istorije u simulaciji su linearizabilne:** `ClusterHistoryTest` 100 pokretanja i `ClusterWorkloadTest` 200 seed-ova. Raspodela uspešnih operacija po run-u je min 111, medijana 384, max 521.
- **Pravi klaster pod pravim kvarovima:** svaka runda je linearizabilna, potvrđeni upisi se čitaju, a logovi se slažu.
  - Lokalno (Windows, Docker Desktop): 10 uzastopnih pokretanja, 60/60 rundi zeleno.
  - Na CI-ju (Linux, Docker 29): 10 uzastopnih pokretanja, 60/60 (ručno pokretanje sa `runs = 10`).
- **Testovi hvataju greške** (mutacije, nisu commit-ovane):

  | Mutacija | Simulacija | Docker |
  |---|---|---|
  | Čitanje računa i odgovore na zahteve poslate pre čitanja | 5 čvorova, leader u manjini: 50/50; kasni odgovor: 50/48 | — |
  | Potvrde čitanja po odgovoru umesto po peer-u | 50/50 | — |
  | PreVote bez provere „čujem leader-a“ | restart follower-a sa ažurnim logom: 50/50 | — |
  | Čitanje bez runde potvrde (M1) | 16/200 istorija nelinearizabilno | — |
  | Bez pravila tekućeg terma (M2) | samo invarijante (50/50); istorije 0/200 | — |
  | M2 + čitanje pre NOOP-a | checker 100/100 | — |
  | Get lokalno na svakom čvoru | `ClusterHistoryTest` 100/100 | 1 od 6 rundi |
  | Get lokalno samo na čvoru koji misli da je leader | 100/100 | 2–3 od 6 rundi (odsečen i pauziran leader) |

- **Merenja u Docker-u** (laptop):
  - ubijen leader: 0,3–1,1 s bez potvrđenog upisa (na CI-ju 0,2–0,6 s, jer su Docker pozivi brži);
  - pauziran ili odsečen leader: oko 2,1 s, a to određuje klijentov rok od 2 s;
  - kvar na follower-u: ništa vidljivo.

**Provera posle milestone-a 6.** Tabela iznad važi za kraj milestone-a 4. U milestone-u 6 je dodat check-quorum (leader bez odgovora većine odstupa posle 300 ms), pa se deo grešaka teže vidi:
- Mutacija „računaj i odgovore na zahteve poslate pre čitanja“ je u simulaciji padala samo u 146 od 200 pokretanja, jer je stari leader često odstupio pre čitanja. Scenariji su popravljeni: stari odgovori jednog follower-a stižu na svakih 100 ms, pa leader ostaje leader. Sada opet pada 200 od 200.
- Mutaciju M1 (čitanje bez runde potvrde) nasumični workload više nije hvatao (0 od 200), pa je **pojačan**: nova greška zameni leader-a a da on to ne primeti (stari odgovori mu i dalje stižu, sa zakašnjenjem od 1,5 do 2,5 s), a jedan od četiri klijenta samo čita, pa ostaje kod starog leader-a. Sada M1 pada **72 od 200**, a mutacija „računaj i stare odgovore“ **84 od 200**; ispravan kod prolazi svih 200. Hvataju je ciljani testovi: `ClusterHistoryTest` 86 od 100 i scenariji zastarelog čitanja.
- Simulacija sada pada i kad se neki čvor sam zaustavi zbog greške. Ranije je takav čvor samo izgledao nedostupno.

**Lekcija iz koraka 6: test koji prolazi, ali proverava manje nego što misliš.**
- Na CI-ju je odsecanje leader-a koštalo samo 0,3 s upisa, a lokalno 2,1 s. Leader ne odstupa sam kad izgubi većinu (nema check-quorum), pa su klijenti morali da dobijaju greške odmah.
- Uzrok: Docker bira „gateway“ mrežu kontejnera delom po abecednom redu imena mreža i kroz nju objavljuje klijentski port. Testcontainers mreži daje nasumično (UUID) ime. Kad bi to ime došlo pre `bridge`, odsecanje od Raft mreže je odsecalo čvor i od klijenata, pa zastareo leader nije mogao da im se pokaže.
- Rešenje: Raft mreža je sada **interna** (nikad nije gateway). Dodate su i dve provere u svaku rundu: kvar na leader-u mora da dovede novog leader-a, a odsečen čvor mora da odgovara na health check.
- Mutacije i serije su ponovljene posle ispravke.

**NE dokazuju:**
- **Formalnu ispravnost.** Testira se mnogo slučajnih redosleda, ali ne svi (nije TLA+ ni model checking).
- **Skokove sata, kvarove diska, gubitak paketa na nivou TCP-a.**
  - Čvorovi koriste monotoni sat.
  - Diskovi se ne kvare namerno.
  - Izostavljen `fsync` se ne vidi: i pad u simulaciji i `docker kill` gase proces, ne mašinu, pa upisani a ne-`fsync`-ovani bajtovi prežive.
  - `tc` i `iptables` traže `NET_ADMIN`, pa mrežni kvarovi idu samo kroz `docker network disconnect`, `pause` i `kill`.
- **Asimetrične particije u Docker-u** (A čuje B, ali B ne čuje A). Postoje samo u simulaciji.
- **Duplikate upisa.** Ponovljen `Put` posle „outcome unknown“ može da se primeni dvaput. Testovi ga zato beleže kao novu operaciju sa novom vrednošću i ne proveravaju deduplikaciju.
- **`Delete` u Docker testu.** Docker runde koriste samo `Put` i `Get`, da bi „ključ ne postoji“ na kraju jednoznačno značilo „nijedan upis nije potvrđen“. `Delete` je pokriven u simulaciji.
- **Više od 5 čvorova, duge runde, veliko opterećenje.** Runda traje oko 15 s sa 7 klijenata.

---

## 6. Poznata ograničenja i šta dolazi u milestone 5

**Ograničenja danas:**
- **Duplikati pri ponavljanju:** i dalje nema ID-a klijenta ni deduplikacije u state machine-u.
- **Leader hint je samo ID čvora.** Test klijent zato ima mapu ID → adresa. `RAFTKV_ADVERTISED_ADDRESS` ostaje za kasnije.
- **Prozor nedostupnosti posle pauze ili odsecanja leader-a zavisi od klijentovog roka** (2 s u testu, 5 s na serveru). Kraći rok daje brži prelaz, ali više „outcome unknown“ upisa.
- **Docker test čeka u stvarnom vremenu.** To je jedini izuzetak od pravila „bez `Thread.sleep`“, jer sat pravog klastera ne može da se ubaci. Sva čekanja idu kroz `DockerChaosIT.pause` (`test:chaos/DockerChaosIT.java:337`).
- **CI vreme:** ceo build oko 2 min. Chaos job je poseban i traje oko 3–4 min po pokretanju.
- **Checker ima granice:** 100 operacija i 5 miliona konfiguracija po ključu. Duži run mora da koristi više ključeva.

**Milestone 5 (Kubernetes):**
- StatefulSet sa stabilnim imenima čvorova i trajnim volumenima.
- gRPC health probe.
- Isti chaos test, ali protiv podova (brisanje poda umesto `docker kill`).

---

## 7. Osam pitanja za intervju (sa kratkim odgovorima)

1. **Šta znači linearizabilnost, i kako je proveravaš?**
   Svaka operacija izgleda kao da je delovala u jednom trenutku između slanja i odgovora, a čitanje vraća poslednji upis pre tog trenutka. Zapisujem istoriju (poziv, povratak, ishod) i tražim redosled koji je objašnjava: Wing–Gong pretraga sa memoizacijom, posebno po ključu. Ako takav redosled ne postoji, checker daje ključ i najduži ispravan prefiks.

2. **Šta radiš sa operacijom čiji ishod ne znaš?**
   Ostaje otvorena: može da deluje bilo kad posle poziva, ili nikad. Sigurno neuspele su samo `FAILED_PRECONDITION` od follower-a i `INVALID_ARGUMENT`, jer one nikad nisu ušle u log. Kad bih timeout zvao neuspehom, checker bi odbio ispravnu istoriju u kojoj neko pročita taj upis.

3. **Zašto checker po ključu, a ne celu istoriju odjednom?**
   Linearizabilnost je kompoziciona: istorija je linearizabilna akko je svaki objekat (ključ) linearizabilan. Pretraga je eksponencijalna u broju istovremenih operacija, pa manji problemi po ključu prolaze za milisekunde. Uz to limiti: 100 operacija i 5 miliona konfiguracija po ključu. Ako se pretraga ne završi, test pada umesto da kaže „ispravno“.

4. **Kako znaš da tvoji testovi stvarno nešto hvataju?**
   Mutacije. Namerno pokvarim pravilo i proverim da test padne. Primer: kad čitanje računa i stare odgovore, padne 5-čvorni scenario 50/50. Docker test u prvoj verziji **nije** uhvatio leader-a koji čita lokalno, jer su svi klijenti otišli sa odsečenog čvora. Dodao sam vezane čitače i sada ga hvata u 2–3 od 6 rundi (zavisi od toga da li nasumičan čvor pogodi leader-a). Test bez mutacije ne bih mogao da verujem. Isto važi za sam kvar, pa ga test proverava: posle kvara na leader-u mora da vodi drugi čvor, a odsečen čvor mora i dalje da odgovara klijentima. Ta druga provera je otkrila da Docker ponekad pušta klijentski port kroz Raft mrežu (zavisi od imena mreže). Tada je „odsecanje“ bilo potpuna izolacija, a rešenje je interna mreža.

5. **Šta je „ekvivalentan mutant“ i gde si ga imao?**
   To je izmena koda koja ne menja ponašanje, pa je nijedan test ne može uhvatiti. Brojanje glasova po odgovoru umesto po skupu peer-a je takva izmena: svaki peer dobija jedan RequestVote po termu, a gRPC poziv ima najviše jedan odgovor. Nisam menjao transport samo da bih napravio test. Zapisao sam to u DESIGN i ostavio komentar u kodu.

6. **Zašto Figure 8 greška (bez pravila tekućeg terma) ne pokvari nijednu klijentsku istoriju?**
   Odbrana u dubini. Upis iz ranijeg terma je klijentu već javljen kao „outcome unknown“, pa je otvoren. Čitanje čeka da se commit-uje NOOP novog leader-a, a tada je sve pre njega zaista bezbedno. Grešku hvataju invarijante u simulaciji. Checker je vidi tek uz drugu mutaciju (čitanje pre NOOP-a), i tada 100/100.

7. **Koliko traje nedostupnost kad leader padne?**
   Merio sam u Docker-u. Posle `kill` 0,3–1,1 s: veze odmah pucaju, izbori traju 150–300 ms plus PreVote, glasanje i NOOP. Posle `pause` ili odsecanja oko 2,1 s, ali to je klijentov rok od 2 s. Klijent ne zna da je čvor mrtav dok ne istekne rok. Prvo merenje je bilo pogrešno, jer sam merio od kraja Docker poziva, a izbori su već počeli.

8. **Zašto i simulacija i Docker?**
   Simulacija je deterministička: isti seed daje isti pad, svaki korak proverava invarijante, a 200 seed-ova se izvrši za par minuta. Ali sve je to moj model mreže. Docker pokreće pravi jar, pravi gRPC, prave fsync-ove i prave kvarove procesa. Tamo se vidi ono što model ne pokriva, recimo da klijent posle `pause` čeka ceo rok.

---

## 8. „Šta da proverim sam“

Sve komande se pokreću iz korena projekta (u Git Bash-u; na Windows-u umesto `./mvnw` može `mvnw.cmd`).

**1. Svi testovi (bez Docker-a, ~14 min na laptopu, ~2 min na CI-ju):**
```bash
./mvnw verify
```
Na kraju:
```
[INFO] Tests run: 2505, Failures: 0, Errors: 0, Skipped: 0
[INFO] BUILD SUCCESS
```

**2. Samo checker (33 testa, < 1 s):**
```bash
./mvnw test -Dtest=LinearizabilityCheckerTest
```

**3. Istorije u simulaciji, više seed-ova:**
```bash
./mvnw test -Dtest=ClusterWorkloadTest -Dsim.seeds=20 -Dsim.firstSeed=1000
```
Na kraju se ispisuje statistika: ok / sigurno neuspele / otvorene, za čitanja i upise, i najgori seed.

**4. Docker chaos (Docker mora da radi, ~2 min):**
```bash
./mvnw verify -Pchaos -Dtest=NoSuchTest -Dsurefire.failIfNoSpecifiedTests=false
```
Očekivano: `Tests run: 6, Failures: 0` u `DockerChaosIT`, a pre toga tabela merenja, npr.:
```
KILL-LEADER (hit b, the leader): no acknowledged write for 725 ms across the fault (the Docker call took 689 ms); ...
PAUSE-LEADER (hit c, the leader): no acknowledged write for 2151 ms across the fault (the Docker call took 45 ms); ...
```
(`-Dtest=NoSuchTest` preskače unit testove, da bi se pokrenuo samo Docker deo.)

**5. Da li Docker test hvata zastarelo čitanje** (samo na čistom radnom stablu!):
U `src/main/java/io/github/ncitakovic/raftkv/store/RaftKvStore.java`, u metodi `read`, zameni
```java
return node.readIndex().thenApply(index -> stateMachine.get(key));
```
sa
```java
return CompletableFuture.completedFuture(stateMachine.get(key));
```
i pokreni komandu iz koraka 4. Očekivano: bar jedna runda pada sa `NOT linearizable, key ...` i ispisom kao u odeljku 3(b). Vrati izmenu:
```bash
git checkout -- src/main/java/io/github/ncitakovic/raftkv/store/RaftKvStore.java
```

**6. Mutacija koju simulacija hvata, a milestone 3 nije:**
U `src/main/java/io/github/ncitakovic/raftkv/raft/RaftNode.java`, u metodi `confirmReads` (danas linija 469), promeni `> read.afterSeq()` u `> 0` (svaki odgovor u ovom termu se računa, i onaj na zahtev poslat pre čitanja), pa pokreni:
```bash
./mvnw test -Dtest='ClusterReplicationTest#leaderWithAMinority*'
```
Očekivano: 100 padova (50 po mreži) sa `Read not linearizable`. Vrati izmenu kao u koraku 5.

**7. Chaos suite više puta na CI-ju:**
U GitHub-u: Actions → CI → Run workflow → `runs: 10`. Job `chaos` ga pokrene 10 puta zaredom i staje na prvom padu. Izveštaji palog pokretanja ostaju kao artifact `chaos-reports`.
