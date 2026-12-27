# Cijene API

Servis za preuzimanje javnih podataka o cijenama proizvoda u trgovačkim lancima u Republici Hrvatskoj.

Preuzimanje podataka o cijenama proizvoda u trgovačkim lancima u Republici Hrvatskoj
temeljeno je na propisima o objavi cjenika proizvoda i isticanju bazne cijene
(NN 132/2026), koji se primjenjuju od 17.11.2026. Do tada su se primjenjivali propisi
iz NN 75/2025.

Trenutno podržani trgovački lanci:

* Konzum
* Lidl
* Plodine
* Spar
* Tommy
* Studenac
* Kaufland
* Eurospin
* dm
* KTC
* Metro
* Trgocentar
* Žabac
* Vrutak
* Ribola
* NTL
* Boso
* Brodokomerc
* Lorenco
* Trgovina Krk
* Roto
* Jadranka Trgovina
* Gavranović
* Branka
* Djelo Vodice
* Bure
* Dukat
* Diskont Stanić (zahtjeva Google API ključ za pristup javnom Google Driveu)
* Stridon
* Pivac
* Bipa
* ZooCity
* Pet Centar
* iNovine
* Tisak
* INA
* Petrol
* Mueller
* Tifon
* Shell
* Slavonija Bošković
* Robin
* Bakmaz
* Djelo

Popis trgovačkih lanaca preuzet sa [IamMusavaRibica/cijene.org](https://github.com/IamMusavaRibica/cijene.org) repozitorija
pod AGPL licencom, od kojeg smo i posudili podršku za neke od podržanih trgovačkih lanaca. Hvala!

## Softverska implementacija

Softver je izgrađen na Pythonu a sastoji se od dva dijela:

* Crawler - preuzima podatke s web stranica trgovačkih lanaca (`crawler`)
* Web servis - API koji omogućava pristup podacima o cijenama proizvoda (`service`)

## Instalacija

Za instalaciju crawlera potrebno je imati instaliran Python 3.13 ili noviji. Preporučamo korištenje `uv` za setup projekta:

```bash
git clone https://github.com/senko/cijene-api.git
cd cijene-api
uv sync --dev
```

### Docker

Projekt uključuje potpunu Docker konfiguraciju za lakše pokretanje i deployment. Docker setup omogućava:

* Containeriziran API servis s PostgreSQL bazom podataka
* Automatsko pokretanje crawler servisa
* Razvojno okruženje s hot reload funkcionalnosti
* Automatizirano cron pokretanje crawler-a

Za detaljne Docker instrukcije, konfiguraciju i sve opcije pokretanja, pogledajte [DOCKER.md](DOCKER.md).

**Brza instalacija s Docker-om:**

```bash
git clone https://github.com/senko/cijene-api.git
cd cijene-api
cp .env.docker.example .env
# Uredite .env prema potrebi
docker-compose up -d
```

**Pokreni samo crawler unutar Docker-a**

```bash
docker build -f crawler.Dockerfile -t crawler .
docker run -v $(pwd)/output:/app/output crawler -c "dm, eurospin, kaufland, konzum, lidl, metro, plodine, spar, studenac, zabac" -z false -v info ./output
```

## Korištenje

### Crawler

Za pokretanje crawlera potrebno je pokrenuti sljedeću komandu:

```bash
uv run -m crawler.cli.crawl /path/to/output-folder/
```

Ili pomoću Pythona direktno (u adekvatnoj virtualnoj okolini):

```bash
python -m crawler.cli.crawl /path/to/output-folder/
```

Crawler prima opcije `-l` za listanje podržanih trgovačkih lanaca, `-d` za
odabir datuma (default: trenutni dan), `-c` za odabir lanaca (default: svi),
`-z false` ako ne treba izraditi ZIP arhivu, `-v` za razinu logiranja (default:
`warning`; `-v info` prikazuje broj trgovina i cijena po lancu) te `-h` za ispis
pomoći.

### Dnevno preuzimanje

`crawler.cli.daily` preuzima podatke za jedan datum tako da pokreće crawler za
sve lance istovremeno, svaki lanac u zasebnom procesu. Podaci ostaju u
`ROOT/data/DATUM/` između pokretanja, pa svako sljedeće pokretanje ponovno
preuzima samo lance čiji podaci nedostaju ili su nepotpuni. Lanac je potpun kad
je broj trgovina barem 99%, a broj proizvoda i broj cijena barem 95% očekivanog
broja iz tablice `EXPECTED` u `crawler/cli/daily.py` (tablicu treba ručno
ažurirati kad lanac otvori ili zatvori trgovine). Novi pokušaj se sprema u
`ROOT/staging/DATUM/` i zamjenjuje postojeće podatke lanca samo ako ima više
podataka (uspoređuje se broj cijena, pa trgovina, pa proizvoda). Proces koji
radi dulje od 3 sata se prekida. Kad se podaci promijene, `run` ponovno izradi
`DATUM.zip` u privremenu datoteku i preimenuje je, tako da se djelomična
arhiva nikad ne vidi. Ako za datum postoji ZIP, a ne postoje podaci, `run`
počinje od ZIP-a. Izlaz svakog lanca je u `ROOT/logs/DATUM/<lanac>.log`, a
tablica stanja na kraju ide na stdout. `run` završava s kodom 1 ako nakon
pokretanja ne postoji ZIP (nijedan lanac nema podatke). Vršna potrošnja
memorije po lancu prikazuje se samo na Linuxu i macOS-u.

```bash
# Preuzimanje za danas (ili -d YYYY-MM-DD); ZIP ide u ROOT ili u --archive-dir
uv run -m crawler.cli.daily run /path/to/root/ --archive-dir /path/to/archives/

# Samo određeni lanci
uv run -m crawler.cli.daily run /path/to/root/ -c konzum,lidl

# Ponovno preuzimanje lanca iako je potpun; novi rezultat zamjenjuje stari
# ako ima barem jednu trgovinu
uv run -m crawler.cli.daily run /path/to/root/ --force konzum

# Stanje za datum, bez preuzimanja (--json za strojno čitljiv ispis)
uv run -m crawler.cli.daily status /path/to/root/ -d YYYY-MM-DD --json

# Brisanje podataka, logova i pokušaja starijih od 7 dana (ZIP arhive ostaju)
uv run -m crawler.cli.daily cleanup /path/to/root/ --keep-days 7
```

### Pokretanje u Windows okolini

**Napomena:** Za Windows korisnike - postavite vrijednost `PYTHONUTF8` environment varijable na `1` ili pokrenite python s `-X utf8` flag-om kako bi izbjegli probleme s character encodingom. Više detalja [na poveznici](https://github.com/senko/cijene-api/issues/9#issuecomment-2911110424).

### Google Drive API ključ

Diskont Stanić sprema podatke o cijenama na Google Drive, koji ne dozvoljava anonimni pristup (download datoteke). Za pristup podacima potrebno je imati Google Cloud račun i kreirati API ključ sa pristupom za Google Storage / Google Drive. Taj ključ treba staviti u `.env` datoteku (vidjeti `.env.example` - to je jedina opcija koja je potrebna za crawler dio).

### Web servis

Web servis koristi PostgreSQL bazu podataka za pohranu podataka o cijenama.

#### Konfiguracija okruženja

Projekt koristi različite primjere environment datoteka za različite načine pokretanja:

- **`.env.example`** - za lokalni razvoj (bez Docker-a)
- **`.env.docker.example`** - za Docker deployment

Za lokalni razvoj, kreirajte datoteku `.env` na osnovu `.env.example`:

```bash
cp .env.example .env
# Uredite .env prema potrebi za lokalni razvoj
```

Prije pokretanja servisa, kreirajte datoteku `.env` sa konfiguracijskim varijablama.
Primjer datoteke sa zadanim (default) vrijednostima za lokalni razvoj može se naći u `.env.example`.

Nakon što ste kreirali `.env` datoteku, pokrenite servis koristeći:

```bash
uv run -m service.main
```

Servis će biti dostupan na `http://localhost:8000` (ako niste mijenjali port), a na
`http://localhost:8000/docs` je dostupna Swagger dokumentacija API-ja.

#### Uvoz podataka

Servis drži podatke u PostgreSQL bazi podataka. Za uvoz podataka iz CSV
datoteka koje kreira crawler, možete koristiti sljedeću komandu:

```bash
uv run -m service.db.import /path/to/csv-folder/
```

CSV folder treba biti imenovan u `YYYY-MM-DD` formatu, gdje `YYYY-MM-DD`
predstavlja datum za koji se podaci uvoze, i sadržavati CSV datoteke u
istom formatu kakve generira crawler (*ne* CSV datoteke skinute sa stranica
nekog trgovačkog lanca!). Umjesto foldera može se navesti i ZIP arhiva
`YYYY-MM-DD.zip` istog sadržaja (npr. dnevna arhiva s cijene.dev), a može se
navesti i više foldera ili arhiva odjednom.

Ponovni uvoz istog datuma dodaje samo cijene kojih još nema u bazi, a postojeće
ne mijenja. Statistike se računaju samo za lance koji su dobili nove cijene ili
čije statistike ne odgovaraju cijenama u bazi.

Ako uvoz jednog lanca ne uspije, greška se logira i uvoz nastavlja s ostalim
lancima i statistikama, a naredba završava s kodom 1.

##### Opcije za uvoz

Moguće je preskočiti računanje statistika tijekom uvoza (što može značajno ubrzati proces):

```bash
uv run -m service.db.import -s /path/to/csv-folder/
# ili
uv run -m service.db.import --skip-stats /path/to/csv-folder/
```

Moguće je uvesti samo neke lance (npr. nakon naknadnog preuzimanja jednog lanca).
Statistike se tada računaju samo za te lance, i to po istom pravilu. Ako za neki
od navedenih lanaca nema podataka, naredba završava s kodom 1:

```bash
uv run -m service.db.import -c vrutak,dukat /path/to/csv-folder/
```

Za debug informacije koristite `-d` opciju:

```bash
uv run -m service.db.import -d /path/to/csv-folder/
```

#### Računanje statistika

Za računanje statistika bez uvoza podataka (korisno za već uvezene podatke), koristite dedicirani stats servis:

```bash
# Računanje statistika za jedan datum
uv run -m service.db.stats 2024-01-15

# Više datuma odjednom
uv run -m service.db.stats 2024-01-15 2024-01-16 2024-01-17

# S debug informacijama
uv run -m service.db.stats -d 2024-01-15
```

Stats servis može se koristiti za:
- **Ponovno računanje statistika** nakon promjena u bazi podataka
- **Batch procesiranje** statistika za više datuma
- **Nezavisan rad** od import procesa za bolje performanse

#### Brisanje starih cijena (opcionalno)

Tablica `prices` (cijene po trgovinama) raste za više milijuna redaka
dnevno. Ukoliko želite brisati stare detaljne podatke o cijenama
(`prices` tablica), možete koristiti `clean_prices` naredbu:

```bash
# Brisanje cijena starijih od 30 dana
uv run -m service.db.clean_prices --keep-days=30

# Samo prikaz broja redaka za brisanje, bez brisanja
uv run -m service.db.clean_prices --keep-days=30 --dry-run

# S debug informacijama
uv run -m service.db.clean_prices --keep-days=30 -d
```

Opcija `--keep-days` je obavezna i mora biti između 7 i 360. Skripta briše
cijene čiji je datum stariji od današnjeg datuma umanjenog za zadani broj
dana.

Što ostaje:
- Najnoviji podaci svakog lanca, i kad su stariji od granice, kako bi API i
  dalje prikazivao lance koji su prestali objavljivati cijene. Za takve
  lance skripta ispisuje upozorenje.
- Izračunate statistike (`chain_prices` i `chain_stats`) za sve datume.

Napomene:
- Ako naknadno uvezete podatke za datum stariji od granice, sljedeće
  pokretanje obrisat će cijene po trgovinama za taj datum. Statistike ostaju.
- Svaki datum briše se u zasebnoj transakciji. Ako prekinete skriptu,
  obrisani datumi ostaju obrisani, a sljedeće pokretanje nastavlja od
  sljedećeg datuma.
- (PostgreSQL) Nakon brisanja skripta pokreće `VACUUM` i `ANALYZE` na
  tablici `prices`, kako bi baza mogla ponovo koristiti oslobođeni
  prostor. Datoteke baze se ne smanjuju. Na velikoj bazi to traje
  nekoliko minuta i može dosta opteretiti disk.
- (PostgreSQL) Ako nakon `VACUUM`-a u tablici ostane puno obrisanih redaka,
  skripta ispisuje upozorenje. Najčešći uzrok je transakcija koja je bila
  otvorena prije brisanja. Te retke uklanja sljedeće pokretanje.
- Pokrećite skriptu jednom dnevno, u vrijeme slabog prometa, i ne u isto
  vrijeme kad i uvoz podataka, ponovno pokretanje API-ja ili deploy. Uvoz i
  API pri pokretanju ažuriraju shemu baze i čekaju da `VACUUM` završi, a za
  to vrijeme blokiraju upite na tablicu `stores`, tj. veći dio API-ja.

Primjer za cron (svaki dan u 4:00):

```
0 4 * * * cd /path/to/cijene && /path/to/uv run --frozen -m service.db.clean_prices --keep-days=30
```

## Dodatni podaci o proizvodima i trgovinama

Dodatni pročišćeni podaci o proizvodima (naziv, marka, količina, jedinica mjere)
za najčeših ~30 tisuća proizvoda dostupni su u `enrichment/products.csv` datoteci
a mogu se uvesti u bazu koristeći sljedeću komandu:

```bash
uv run -m service.db.enrich -p enrichment/products.csv
```

Dodatni podaci o trgovinama (adresa, geolokacija, telefon) dostupni su u
`enrichment/stores.csv` datoteci a mogu se uvesti u bazu koristeći sljedeću
komandu:

```bash
uv run -m service.db.enrich -s enrichment/stores.csv
```

Crawleri za Pivac, Bipa, ZooCity, Pet Centar, INA, Petrol, Mueller, Tifon,
Shell, Slavonija Bošković, Robin i Bakmaz čitaju tip, adresu, grad i poštanski broj
trgovine iz `enrichment/stores.csv`, jer cjenici tih lanaca nemaju
upotrebljivu adresu. Kad takav lanac otvori novu trgovinu, treba je dodati u
tu datoteku. Do tada crawler zapisuje njezine cijene, ali s praznom adresom,
i logira upozorenje `Unknown <lanac> store`.

Crawler za Djelo također čita `enrichment/stores.csv` (naselje i koordinate
iz popisa trgovina na djelo.hr). Njegovi cjenici imaju adresu u nazivu
datoteke, pa nova trgovina do dodavanja u tu datoteku zadržava adresu iz
naziva, uz isto upozorenje.

#### Kreiranje korisnika

Neki API endpointovi zahtijevaju autentifikaciju. Korisnike možete kreirati
direktno u bazi podataka koristeći SQL, npr:

```sql
INSERT INTO users (name, api_key, is_active) VALUES ('Senko', 'secret-key', TRUE);
```

## Cijene API

[Cijene API](https://cijene.dev) je javno dostupna instanca ovog servisa koja
objavljuje dnevne arhive cijena (rezultat crawlera), kao i API za pretraživanje
i pristup cijenama, za komercijalnu (uz pretplatu) i nekomercijalnu (besplatnu)
upotrebu.

## Licenca

Ovaj projekt je licenciran pod [AGPL-3 licencom](LICENSE).

Podaci prikupljeni putem ovog projekta su javni i dostupni svima, temeljem
propisa o objavi cjenika proizvoda i isticanju bazne cijene (NN 132/2026),
odnosno za podatke do 16.11.2026. temeljem NN 75/2025.

Pročišćeni CSV podaci o proizvodima
([`enrichment/products.csv`](enrichment/products.csv))
dostupni su pod [CC BY-NC-SA licencom](https://creativecommons.org/licenses/by-nc-sa/4.0/).
