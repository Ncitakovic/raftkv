# Milestone 1 (trajni key-value store na jednom čvoru), objašnjeno

Ovaj dokument objašnjava šta je urađeno u milestone-u 1, jednostavno i sa primerima. Detaljan dizajn (na engleskom) je u [DESIGN.md](DESIGN.md), sekcija 2.

Milestone 1 je napisan pre Raft-a: commit `344c244`. Kasniji milestone-i su ga promenili, ali su ideje ostale iste:
- `WriteAheadLog` je u milestone-u 3 postao `RaftLog`: isti format zapisa, plus term i zaglavlje fajla;
- `DurableKvStore` je zamenjen sa `RaftKvStore`, a jedan čvor je danas Raft klaster sa jednim članom.

Zato dokument opisuje ideje iz milestone-a 1, a brojevi linija (`fajl:linija`) pokazuju gde su te ideje **danas** u kodu. Putanje su skraćene:
- `log/RaftLog.java` znači `src/main/java/io/github/ncitakovic/raftkv/log/RaftLog.java`;
- `test:` ispred putanje znači `src/test/java/io/github/ncitakovic/raftkv/...`.

---

## 1. Šta milestone 1 radi (za nekog ko ne zna Raft)

Jedan server čuva parove ključ → vrednost i nudi tri operacije preko gRPC-a: `Put`, `Get` i `Delete`. To liči na mali Redis, ali sa jednim obećanjem koje je važnije od brzine:

> **Kad server kaže „upisano“, taj upis preživljava pad servera.**

Za to su potrebna tri dela:

1. **Write-ahead log (WAL).**
   - Svaki upis se prvo doda na kraj fajla na disku i pozove se `fsync`. Tek tada podatak stvarno stoji na disku, a ne samo u kešu operativnog sistema.
   - Tek posle toga se menja mapa u memoriji, i tek onda klijent dobija odgovor.
2. **Oporavak posle pada.**
   - Pri pokretanju server čita log od početka i ponovo primenjuje sve upise (replay).
   - Ako je pao usred pisanja, poslednji zapis je možda polovičan („torn write“). CRC32 checksum to otkrije, pa se polovični rep odseče.
   - Takav zapis nikad nije dobio `fsync`, pa nikad nije ni potvrđen klijentu. Odsecanje zato ne gubi ništa što je klijentu obećano.
3. **State machine odvojen od loga.**
   - Log je izvor istine, a mapa u memoriji je samo posledica loga.
   - Isti log uvek daje istu mapu. Na toj pretpostavci počiva i Raft: ako svi čvorovi primene iste komande istim redom, svi imaju iste podatke.

Uz to: Docker image koji ne radi kao root, Docker Compose, GitHub Actions CI i dokument sa planom za Raft.

---

## 2. Mapa koda

**U milestone-u 1** (commit `344c244`):

| Klasa | Šta radi |
|---|---|
| `server/KeyValueService` | gRPC API. Proverava ulaz: ključ nije prazan i ima najviše 1 KiB, vrednost najviše 1 MiB. Greške pretvara u gRPC status kodove. |
| `store/DurableKvStore` | Jedna brava, zatim upis u WAL, `fsync`, primena na state machine i odgovor. |
| `log/WriteAheadLog` | Fajl sa zapisima `[dužina][crc32][payload]`. Oporavak sa odsecanjem polovičnog repa. |
| `log/Command`, `log/LogEntry` | Komanda (`PUT`/`DELETE`, ključ, vrednost) i zapis loga (indeks + komanda). |
| `store/KvStateMachine` | Mapa u memoriji. Primenjuje zapise strogo redom, svaki tačno jednom. |
| `RaftKvServer` | `main`: čita konfiguraciju iz promenljivih okruženja i pokreće gRPC server sa health i reflection servisima. |

**Danas** (gde su iste ideje):

| Ideja | Gde je danas |
|---|---|
| Format zapisa i oporavak | `log/RaftLog.java:22`–`49` (opis formata), `replay` na `:459` |
| `fsync` pre nego što se upis vrati | `log/RaftLog.java:298` (`channel.force`) |
| Odsecanje polovičnog repa | `log/RaftLog.java:159`–`171` |
| Deterministička primena, strogo redom | `store/KvStateMachine.java:46`–`59` |
| Provera ulaza | `server/KeyValueService.java:53`–`54` (limiti) |
| Stari log iz milestone-a 1 | `RaftKvServer` ga prepozna, upozori i ne dira ga (`test:RaftKvServerTest.java:142`) |

---

## 3. Tri toka korak po korak

### (a) Jedan `Put`

`grpcurl -d '{"key":"user:1","value":"Tmlrb2xh"}' localhost:50051 raftkv.v1.KeyValue/Put`

1. `KeyValueService` proveri ključ i vrednost. Prazan ključ ili prevelika vrednost daje `INVALID_ARGUMENT`, i ništa se ne upisuje.
2. `DurableKvStore.write` uzme bravu. Upisi zato idu jedan po jedan i dobijaju uzastopne indekse 1, 2, 3, …
3. WAL napravi zapis:
   - `payload = [index][type][keyLen][key][valueLen][value]`;
   - `crc32(payload)` i dužina idu ispred njega.
   Zapis se doda na kraj fajla i pozove se `FileChannel.force` (`fsync`).
4. Tek posle `fsync`-a zapis se primeni na `KvStateMachine`: `data.put("user:1", ...)`.
5. Tek tada klijent dobije odgovor.

Ključ je redosled: korak 3 se završi pre koraka 5. **Ne postoji trenutak u kom je klijent dobio „OK“, a upis nije na disku.** Raft čvor treba isto obećanje pre nego što odgovori leader-u na `AppendEntries`. Zato je milestone 1 temelj za sve što sledi.

### (b) Pad usred upisa i oporavak

Server je upisao zapise 1–41. Zapis 42 je stigao do diska samo do pola, i tada je nestalo struje.

1. Pri pokretanju log se čita od početka (danas `RaftLog.replay`, `log/RaftLog.java:459`).
2. Za svaki zapis: pročitaj dužinu i checksum. Ako bi zapis prešao kraj fajla, ili dužina nema smisla (≤ 0 ili veća od maksimuma), stani (`:470`).
3. Pročitaj payload i izračunaj CRC32. Ako se ne poklapa, stani (`:477`).
4. Zapisi 1–41 su ispravni. Kod zapisa 42 se staje, fajl se skrati na kraj zapisa 41, pa ponovo `fsync` (`:159`–`171`).
5. Zapis 42 nikad nije dobio `fsync`, pa ga klijent nikad nije dobio kao „OK“. Odsecanje je bezbedno.

Šta se **ne** odseca: zapis sa ispravnim checksum-om, ali sa pogrešnim indeksom (rupa: 41 pa 43). Pad usred pisanja to ne može da napravi. To znači da je fajl oštećen na neki drugi način ili da ga je neko menjao. Tada server **odbija da se pokrene** i ne dira fajl (`:488`). Odsecanje bi tu tiho izgubilo potvrđene upise.

Isto važi za oštećen zapis **iza kog postoji ispravan zapis** (npr. zapis 20 od 41): zapis 20 je verovatno davno potvrđen, pa server odbija da se pokrene (`:164`). Izuzetak je grupa zapisa sa jednim `fsync`-om (batch). Kod nestanka struje disk može da upiše kasniji sektor, a raniji ne. Izgubljen sektor se čita kao same nule, pa se takva grupa odseca kao i svaki polovičan rep.

Na kraju otvaranja se uvek poziva `fsync` (`:171`). Ako je proces ubijen između `write` i `fsync`, zapisi su ispravni, ali možda samo u kešu operativnog sistema, a čvor će ih od tog trenutka računati kao sačuvane.

### (c) Restart

1. `docker compose restart` (ili `kill -9` pa novo pokretanje).
2. Server otvori log i primeni redom svih 41 zapisa na praznu mapu.
3. `KvStateMachine.apply` proverava da svaki indeks bude tačno `lastApplied + 1` (`store/KvStateMachine.java:47`). Zapis van reda ili ponovljen zapis je greška u programu, ne nešto što treba preskočiti.
4. Mapa je ista kao pre pada. Test `dataSurvivesARestartByReplayingTheRaftLog` (`test:RaftKvServerTest.java:66`) to radi preko pravog gRPC-a.

---

## 4. Pet najvažnijih pravila/invarijanti i gde su u kodu

| # | Pravilo | Zašto | Gde (danas) |
|---|---|---|---|
| 1 | **`fsync` pre odgovora.** Upis se potvrdi tek kad je na disku. | Bez toga bi „OK“ bilo obećanje koje pad može da poništi. | `log/RaftLog.java:298` |
| 2 | **Svaki zapis ima dužinu i CRC32.** | Dužina omogućava skok sa zapisa na zapis. CRC otkriva polovičan zapis i oštećene bitove. | `log/RaftLog.java:27`, `:470`, `:477` |
| 3 | **Odseca se samo ono što pad može da napravi**, tj. polovičan rep. Sve ostalo (rupa u indeksima, oštećen zapis pre ispravnog, nepoznat format) odbija otvaranje. | Polovičan rep nikad nije potvrđen, pa je odsecanje bezbedno. Rupa u sredini nije posledica pada, i „popravka“ bi izgubila potvrđene upise. | `log/RaftLog.java:159`–`171` (odsecanje), `:164`, `:488`, `:493` (odbijanje) |
| 4 | **Log je izvor istine; state machine je deterministički i primenjuje zapise strogo redom, tačno jednom.** | Isti log daje isto stanje. U Raft-u to znači: isti log na svim čvorovima daje iste podatke. | `store/KvStateMachine.java:46`–`59` |
| 5 | **Upisi imaju jedan redosled** (u M1 jedna brava, danas jedna Raft nit). | Indeksi moraju biti uzastopni, a primena mora pratiti redosled u logu. | danas `raft/RaftNode.java` (sav Raft rad na jednoj niti) |

Još jedan detalj: `get` vraća **kopiju** vrednosti (`store/KvStateMachine.java:83`), pa pozivalac ne može da promeni stanje mimo loga (test `returnedValuesCannotMutateState`).

---

## 5. Šta testovi dokazuju, a šta NE

**Dokazuju** (danas u `RaftLogTest`, `KvStateMachineTest`, `KeyValueServiceTest`, `RaftKvServerTest`):
- **polovičan zapis se odseče, a sve pre njega ostaje** (`tornRecordAfterATruncateIsDroppedOnOpen`, `recordWithABadChecksumAtTheEndIsDropped`);
- **oštećen zapis pre ispravnog se odbija**, a fajl ostaje netaknut (`damageBeforeAnIntactRecordIsRefusedAndTheFileLeftUntouched`), dok se grupa sa izgubljenim sektorom odseca (`batchThatLostASectorIsDroppedEvenIfLaterRecordsAreIntact`);
- **zapisi nađeni pri otvaranju dobijaju `fsync`** (`recordsFoundOnOpenAreForcedToDisk`);
- **nepotpuno zaglavlje daje prazan log** (pad dok se fajl tek pravio): `incompleteHeaderStartsAnEmptyLog`;
- **tuđ fajl, nepoznata verzija, rupa u indeksima i term koji ide unazad se odbijaju**, a fajl ostaje netaknut;
- **isti zapisi daju isto stanje na svakoj „replici“** (`sameEntriesProduceSameStateOnEveryReplica`), a zapis van reda ili ponovljen zapis se odbija;
- **svaki gRPC status kod** za loš ulaz;
- **podaci preživljavaju restart** pravog servera preko pravog gRPC-a.

**NE dokazuju:**
- **Da disk zaista čuva ono što je `fsync` potvrdio.** Neki diskovi i virtuelne mašine lažu o `fsync`-u. To se ne može testirati iz Jave.
- **Pravi nestanak struje.** Testovi prave polovičan zapis ručno, odsecanjem fajla. Ne gase mašinu.
- **Oštećenje poslednjeg zapisa.** Izgleda isto kao polovičan zapis, pa se odseca čak i ako je bio potvrđen. Isto važi za oštećen zapis čija vrednost sadrži ceo sektor nula.
- **Oštećenje u sredini fajla koje slučajno prođe CRC32.** CRC32 je provera, a ne kriptografski hash. Šansa za takav slučaj je oko 1 prema 4 milijarde po oštećenom zapisu.
- **Performanse.** `fsync` po upisu je spor (od stotina mikrosekundi do više milisekundi, zavisno od diska). Merenja dolaze u milestone-u 6.

---

## 6. Poznata ograničenja i šta dolazi u milestone 2

**Ograničenja (svesni kompromisi):**
- **`fsync` za svaki upis.** Group commit (jedan `fsync` za više upisa) dolazi u milestone-u 6, posle merenja.
- **Svi podaci su u memoriji.** Nema LSM ni B-stabla. Fokus je na konsenzusu, ne na storage engine-u.
- **Log raste zauvek.** Restart traje sve duže. Snapshot-ovi dolaze u milestone-u 6.
- **Sopstveni binarni format umesto protobuf-a.** Fiksan raspored čini otkrivanje polovičnog zapisa trivijalnim i odvaja log od API šeme.
- **Jedan čvor.** Ako padne, nema usluge dok se ne vrati. Podaci se ipak ne gube.

**Milestone 2 (izbor leader-a):**
- `currentTerm` i `votedFor` se čuvaju na disku pre svakog odgovora;
- `RequestVote` preko gRPC-a, nasumični istek izbora, PreVote;
- simulacioni testovi sa lažnim satom.

---

## 7. Osam pitanja za intervju (sa kratkim odgovorima)

1. **Šta je write-ahead log i zašto „ahead“?**
   Promena se prvo zapiše u log na disku, a tek onda primeni na podatke. Posle pada log kaže šta je bilo potvrđeno, pa se stanje može ponovo izgraditi. „Ahead“ znači da je zapis u logu uvek ispred primene i odgovora.

2. **Zašto `fsync`, kad `write` već vrati uspeh?**
   `write` samo stavi podatke u keš operativnog sistema (page cache). Ako nestane struje, oni nestaju. `fsync` (`FileChannel.force`) čeka da disk potvrdi zapis. Zato odgovor klijentu ide tek posle njega.

3. **Kako otkrivaš polovičan zapis posle pada?**
   Svaki zapis ima dužinu i CRC32 payload-a. Ako zapis prelazi kraj fajla, ima besmislenu dužinu ili pogrešan CRC, to je kraj ispravnog dela. Ako iza njega nema ispravnog zapisa, fajl se skrati tu i ponovo se pozove `fsync`. Ako ga ima, to nije polovičan rep i server odbija da se pokrene.

4. **Zašto je odsecanje bezbedno?**
   Polovičan zapis nikad nije završio `fsync`, a odgovor klijentu ide tek posle `fsync`-a. Dakle, nijedan klijent nije čuo „OK“ za taj zapis.

5. **Zašto ne odsečeš i kad nađeš rupu u indeksima?**
   Pad pri dodavanju na kraj može da napravi samo polovičan **rep**. Rupa u sredini znači nešto drugo: bug, ručnu izmenu ili oštećen disk. Odsecanje bi tada tiho bacilo potvrđene upise. Bolje je odbiti pokretanje i pustiti čoveka da pogleda.

6. **Zašto su log i state machine odvojeni?**
   Log je istina, a mapa je izvedena iz njega. Deterministička primena znači da isti log uvek daje istu mapu. To je osnova replikacije: Raft se dogovara samo o logu, a svaki čvor primenjuje isti log na svoju kopiju.

7. **Koja je cena `fsync`-a po upisu i kako bi je smanjio?**
   Svaki upis čeka disk, od stotina mikrosekundi na SSD-u do više milisekundi. Group commit skuplja više upisa koji čekaju i radi jedan `fsync` za sve, a svakom šalje odgovor posle njega. Ista garancija, veći protok. Planirano za milestone 6, posle merenja.

8. **Zašto sopstveni format, a ne protobuf u logu?**
   Fiksno zaglavlje (dužina + CRC) radi nezavisno od sadržaja, pa se oporavak ne oslanja na parsiranje šeme. Log ne zavisi od API šeme koja može da se menja. Payload je i dalje mali i jednostavan za čitanje.

---

## 8. „Šta da proverim sam“

Sve komande se pokreću iz korena projekta (u Git Bash-u; na Windows-u umesto `./mvnw` može `mvnw.cmd`).

**1. Testovi loga i state machine-a (par sekundi):**
```bash
./mvnw test -Dtest='RaftLogTest,KvStateMachineTest'
```

**2. Server lokalno i jedan upis** (treba [grpcurl](https://github.com/fullstorydev/grpcurl)):
```bash
./mvnw -q package -DskipTests
java -jar target/raftkv.jar &            # sluša na :50051, podaci u ./data
grpcurl -plaintext -d '{"key":"user:1","value":"Tmlrb2xh"}' localhost:50051 raftkv.v1.KeyValue/Put
grpcurl -plaintext -d '{"key":"user:1"}' localhost:50051 raftkv.v1.KeyValue/Get
```
Vrednosti su bajtovi, pa su u JSON-u base64 (`Tmlrb2xh` = „Nikola“).

**3. Restart:** ugasi server (`kill %1`, ili `kill -9` za „pad“), pokreni ga ponovo i ponovi `Get`. Vrednost je i dalje tu. U logu servera piše `Opened Raft log data/raft-log with N entries`.

**4. Polovičan zapis „ručno“:** kad je server ugašen, skrati fajl za par bajtova:
```bash
python -c "import os; p='data/raft-log'; os.truncate(p, os.path.getsize(p) - 3)"
java -jar target/raftkv.jar
```
U logu: `Truncating … bytes of torn or corrupt data at the end of data/raft-log`. Svi upisi pre poslednjeg su i dalje tu.

**5. Loš ulaz:**
```bash
grpcurl -plaintext -d '{"key":""}' localhost:50051 raftkv.v1.KeyValue/Get
```
Odgovor je `InvalidArgument`, a u log se ništa ne upisuje.
