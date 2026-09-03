# Kafka Connect: konveierid ja lihtsad konnektorid

**Kursus:** Apache Kafka arendajatele
**Kestus:** ~50 minutit (loeng) + kaks demot
**Tase:** Kesktase — eeldame, et Kafka teemad, partitsioonid, producer ja consumer on eelmistest päevadest selged ning et `docker compose` ja `curl` on tuttavad.

---

## 🎯 Õpiväljundid

Pärast seda loengut oskad:

- selgitada, millal andmete liigutamiseks valida Kafka Connect ja millal producer/consumer API või oma kood;
- kirjeldada Connecti sisemist ehitust — worker, konnektor, ülesanne (task), teisendaja (converter);
- eristada source- ja sink-konnektorit ning nende konfiguratsiooniparameetreid;
- põhjendada, kuidas Connect saavutab skaleeritavuse ja veataluvuse ülesannete ümberjaotamise kaudu;
- käivitada Connecti REST API kaudu lihtsa faili-source ja faili-sink konnektori.

---

## 1. Kust see probleem tuleb

Kafka ise ei tea sinu andmebaasist ega S3-ämbrist midagi. Ta hoiab teemasid ja edastab sõnumeid — punkt. Aga tööl on andmed alati kuskil mujal: PostgreSQL-is, logifailides, Elasticsearchis, mõnes SaaS-i API taga. Keegi peab need Kafkasse tooma ja Kafkast välja viima.

SK-s näeb see välja täpselt nii, nagu klassikalisel ELK-skeemil: Beats kogub hostidelt logid, saadab need Kafkasse puhvriks, sealt Logstash Elasticsearchi ja Kibanasse. Kafka on keskel just sellepärast, et allikaid ja sihtkohti on palju ja need ei tohi üksteist maha tõmmata. See "allikas → Kafka → sihtkoht" muster ongi **andmekonveier**.

Konveieri ehitamine on petlikult lihtne kirjeldada ja tüütu õigesti teha. Paar nõuet, mis eristavad demot tootmisest:

| Nõue | Mida see praktikas tähendab |
|---|---|
| Õigeaegsus | Kas andmed peavad jõudma sekunditega või piisab öisest partiist? |
| Töökindlus | Sõnum ei kao ka siis, kui protsess kukub keset ülekannet |
| Muutuv koormus | Öösel 10 sõnumit/s, hommikul 100 000 — sama kood peab mõlemat vedama |
| Vormingud | Allikas annab CSV, sihtkoht tahab JSON-i skeemiga |
| Teisendused | ETL või ELT — kus andmeid puhastatakse |
| Turvalisus | Krüpteerimine, autentimine, autoriseerimine kogu tee ulatuses |
| Vigade käitlemine | Mida teha "katkise" sõnumiga, mis ei parsu |

*Tabel 1.1. Andmekonveieri tootmisnõuded*

Iga rida selles tabelis on koht, kus oma skript vaikselt sureb kolme kuu pärast. Connecti mõte on, et enamik neist on juba raamistiku sees lahendatud.

---

## 2. Kolm viisi Kafkaga rääkida

Enne kui Connecti juurde läheme, tasub teada, millal teda **mitte** kasutada. Andmete liigutamiseks Kafkasse ja välja on kolm teed.

**Producer / Consumer API** — kirjutad koodi Kafka klientteegiga. Vali see siis, kui saad muuta selle rakenduse koodi, millega ühendust võtad. Sinu enda mikroteenus, mis niikuinii Javas kirjutatud — lisa producer, valmis.

**Kafka Connect** — vali see, kui pead ühenduma olemasoleva süsteemiga, mille koodi sa ei puutu. PostgreSQL, MySQL, S3, Elasticsearch — kellelegi neist sa producerit sisse ei kirjuta. Connecti jaoks on need konnektorid enamasti juba olemas ja valmis, sina ainult seadistad.

**Oma lahendus** — kui on süsteem, millele konnektorit pole olemas. Siis kirjutad ise, kas Connecti konnektori-pluginana või täiesti eraldi.

Praktikas: kui sa hakkad kirjutama tarbijat, kes loeb Kafkast ja `INSERT`-ib Postgresi, siis peatu. See konnektor on olemas, on testitud ja oskab asju, mida sinu esimene versioon ei oska — nihete haldust, uuesti proovimist, partiide kaupa kirjutamist.

---

## 3. Mis Kafka Connect on

Kafka Connect on süsteem, mis pakub skaleeritava ja paindliku viisi andmete kopeerimiseks Kafka ja teiste süsteemide vahel. Ta ei ole eraldi toode ega eraldi server — ta tuleb Kafka enda distributsiooniga kaasa ja käivitub omaette protsessina Kafka klastri kõrval.

Kaks asja, mida ta annab:

- **käitusaja** (runtime) konnektori-pluginate jooksutamiseks;
- **ühise raamistiku**, mis lahendab kõigi konnektorite eest ära need tüütud osad — konfiguratsiooni haldus, nihete salvestus, paralleelsus, vigade käitlemine, automaatne taastumine, REST API.

Selle tulemus on jaotus, mida tasub meelde jätta: **konnektori autor kirjutab ainult loogika "kuidas Postgresist read kätte saada"**, kõik ülejäänu — mastaap, taastumine, nihked — on raamistiku õlul. Sina konnektori kasutajana ei kirjuta üldse midagi, saadad ainult JSON-konfiguratsiooni.

Konnektorid jagunevad kahte suunda:

- **source-konnektor** loeb välisest süsteemist ja kirjutab Kafkasse (Postgres → Kafka);
- **sink-konnektor** loeb Kafkast ja kirjutab välisesse süsteemi (Kafka → S3).

Confluent Hubis on neid sadu — JDBC, Debezium (CDC andmebaasidest), Elasticsearch, S3, Snowflake, MongoDB. Enne oma lahenduse kirjutamist tasub sinna vaadata.

---

## 4. Käivitamine ja REST API

Connect käivitub ühe skriptiga. Kaasaegne Kafka jookseb **KRaft-režiimis**, seega ZooKeeperit enam ei käivita — ZK on vananenud ja Kafka 4.0-st täielikult eemaldatud. Vanades juhendites ja OTUS-e vanemas materjalis näed veel `zookeeper-server-start.sh` rida; jäta see vahele.

```bash
# Broker (KRaft-režiimis, ilma ZooKeeperita)
$ bin/kafka-server-start.sh -daemon config/server.properties

# Connect hajusrežiimis
$ bin/connect-distributed.sh -daemon config/connect-distributed.properties

# Kontroll
$ curl http://localhost:8083
$ curl http://localhost:8083/connector-plugins | jq
```

`connect-distributed.properties` põhiparameetrid, mida pead teadma:

| Parameeter | Tähendus |
|---|---|
| `bootstrap.servers` | Kafka brokerite nimekiri |
| `group.id` | Connecti klastri id — sama id worker'id moodustavad ühe klastri |
| `plugin.path` | Kaust, kust konnektor-pluginad laaditakse |
| `key.converter` / `value.converter` | Vaikimisi teisendajad võtmele ja väärtusele |
| `listeners` | URI-d, kus REST API kuulab |
| `config.storage.topic` | Teema, kuhu salvestatakse konnektorite konfid |
| `offset.storage.topic` | Teema, kuhu salvestatakse source-konnektorite nihked |
| `status.storage.topic` | Teema, kuhu salvestatakse konnektorite ja ülesannete staatus |

*Tabel 4.1. Connecti käivitusparameetrid*

Pane tähele viimast kolme rida. Konfiguratsioon, nihked ja staatus **ei ela failis kettal, vaid Kafka teemades**. See ongi põhjus, miks Connect on veataluv ja skaleeritav — sellest räägime kohe 6. peatükis.

Kõike juhitakse REST API kaudu. Slaidipõhiselt on lai loend, aga igapäevaselt vajad neid:

| Meetod ja tee | Mida teeb |
|---|---|
| `GET /` | Klastri põhiinfo |
| `GET /connector-plugins` | Paigaldatud pluginate loend |
| `GET /connectors` | Aktiivsete konnektorite loend |
| `POST /connectors` | Loob konnektori (JSON `name` + `config`) |
| `GET /connectors/{name}/status` | Konnektori ja ülesannete staatus |
| `PUT /connectors/{name}/config` | Uuendab konfiguratsiooni |
| `PUT /connectors/{name}/pause` \| `/resume` | Peatab / taaskäivitab |
| `DELETE /connectors/{name}` | Kustutab konnektori |

*Tabel 4.2. Enimkasutatavad REST-lõpp-punktid*

Täielik loend on Apache dokumentatsioonis: <https://kafka.apache.org/documentation/#connect_rest>

!!! info "Demo 1"
    Kafka EC2-l käivitame Connecti worker'i broker'i kõrvale ja teeme `curl http://localhost:8083/connector-plugins | jq` — vaatame, mis pluginad karbis kaasas on.

    ```bash
    ~/kafka/bin/connect-distributed.sh -daemon ~/kafka/config/connect-distributed.properties
    curl http://localhost:8083/connector-plugins | jq
    ```

---

## 5. Sisemine ehitus

Connectil on neli mõistet, mille segiajamine teeb hilisema silumise valusaks. Kuus, kui DLQ ja Transform kaasa arvata.

**Worker (töötaja)** on protsess. Connect jookseb kobarana worker-protsesse ja worker on lihtsalt konteiner, kus konnektorid ja ülesanded elavad. Worker vastutab REST-päringute, koodi käivituse, taastumise ja nihete fikseerimise eest. Kui lisad worker'i, lisad võimsust.

**Konnektor (connector)** on koordinaator, mitte tööline. Ta ei liiguta ise ühtki baiti. Tema töö on otsustada, mitmeks ülesandeks töö jagada, ja jaotada koormus nende ülesannete vahel. Üks konnektori isend = üks "töö" (job), mis haldab andmete kopeerimist Kafka ja ühe välise süsteemi vahel.

**Ülesanne (task)** teeb päris töö. Konnektor tükeldab ühe töö mitmeks ülesandeks ja just siit tuleb paralleelsus. Näiteks source-konnektor, mis loeb nelja partitsiooniga voogu, võib teha kaks ülesannet: task 1 võtab partitsioonid 1–2, task 2 võtab 3–4. Iga ülesanne jookseb oma lõimes (Java thread).

**Teisendaja (converter)** hoolitseb serialiseerimise eest. Kafkas on kõik baidijadad, aga Connecti sees on andmetel struktuur. Converter tõlgib ühest teise: sisse tulles baitidest Connecti sisevorminguks, välja minnes tagasi. Vaikimisi valikud on `JsonConverter`, `StringConverter`, `AvroConverter` (Confluent), `ByteArrayConverter`. Vali see paari sikuti — kui producer kirjutas Avroga, peab sink lugema Avroga.

Kaks mõistet lisaks, mida täna sügavuti ei võta:

- **Transform** — kerge ühe-sõnumi teisendus torus (nt lisa väli, muuda teema nime).
- **Dead Letter Queue (DLQ)** — teema, kuhu suunatakse sõnumid, mille töötlemisel tekkis viga. Ilma DLQ-ta üks katkine sõnum peatab kogu ülesande; DLQ-ga läheb ta kõrvale ja töö jätkub.

---

## 6. Skaleeritavus ja ümberjaotus

Nüüd tuleb kokku see, miks nihked-konfid-staatus Kafka teemades elavad. Kuna kogu olek on Kafkas, mitte worker'i kettal, siis worker'id on **omavahel äravahetatavad**.

Kui lisad worker'i klastrisse, ta lihtsalt liitub, loeb oleku Kafkast ja Connect **jaotab ülesanded ümber** nii, et kõigil oleks umbes võrdne koormus. Kui worker kukub või ta korrektselt maha võetakse, tema ülesanded jaotatakse allesjäänute vahel laiali. Seda nimetatakse ümberjaotuseks (rebalance).

Üks nüanss, mis eksamil ja tööl komistuskiviks: **üksiku ülesande krahh ei käivita ümberjaotust.** Ümberjaotus käivitub worker'i tasemel — kui terve worker kaob. Ülesande enda krahhi peetakse erandjuhuks ja seda **ei taaskäivitata automaatselt**. Sellise ülesande pead ise REST API kaudu püsti lükkama:

```bash
$ curl -X POST http://localhost:8083/connectors/{name}/tasks/{taskId}/restart
```

Praktilised järeldused:

- Tootmises käita **vähemalt kaks worker'it** — üks kukub, teine võtab üle.
- Rohkem worker'eid = suurem läbilaskevõime.
- Kui tahad koormusi isoleerida (nt raske S3-eksport ei tohi segada õrna Postgresi CDC-d), käita **eraldi Connecti klastrid** — erinev `group.id`, eraldi olekuteemad.

---

## 7. Lihtsad konnektorid

Kõige lihtsam paar demoks on faili-source ja faili-sink. Aus hoiatus kohe: **FileStreamSource ja FileStreamSink on ametlikult ainult näidiskoonektorid.** Apache dokumentatsioon ütleb otse, et need on õppimiseks ja demoks, mitte tootmiseks. Meile just seepärast head — vähe konfi, näeb kohe, kuidas toru liigub.

Koonektori loomine käib alati sama mustri järgi: POST JSON REST API-le. JSON-il on kaks välja — `name` ja `config`.

**Faili-source** loeb failist ridu ja kirjutab need Kafka teemasse:

```json
{
  "name": "load",
  "config": {
    "connector.class": "FileStreamSource",
    "file": "/data/source.csv",
    "topic": "data"
  }
}
```

```bash
$ curl -X POST --data-binary "@source.json" \
    -H "Content-Type: application/json" \
    http://localhost:8083/connectors
```

**Faili-sink** teeb vastupidist — loeb teemast ja kirjutab faili:

```json
{
  "name": "dump",
  "config": {
    "connector.class": "FileStreamSink",
    "file": "/data/dump.csv",
    "topic": "data"
  }
}
```

Iga koonektori põhiparameetrid, sõltumata tüübist:

| Parameeter | Tähendus |
|---|---|
| `name` | Koonektori unikaalne nimi |
| `connector.class` | Koonektori Java-klass |
| `tasks.max` | Ülesannete maksimaalne arv |
| `key.converter` / `value.converter` | Teisendaja ülekirjutus (valikuline) |
| `topics` \| `topics.regex` | Sink-koonektori sisendteemad (nimekiri või regex) |

*Tabel 7.1. Koonektorite ühisparameetrid*

Pane tähele: source- ja sink-JSON on peaaegu identsed, erineb ainult `connector.class` ja `file`/`topic` roll. Source jaoks on `topic` väljund, sink jaoks on `topic` sisend.

!!! info "Demo 2"
    Teema `data` on Terraformist juba olemas. Käivitame source-koonektori faili peale, jälgime `kafka-console-consumer`-iga (SASL/PLAIN, principal bob) sõnumite jõudmist, siis paneme sink-koonektori sama teema peale ja vaatame, kuidas read teise faili kopeeruvad.

    ```bash
    curl -X POST --data-binary "@source.json" \
        -H "Content-Type: application/json" http://localhost:8083/connectors
    ~/kafka/bin/kafka-console-consumer.sh --topic data \
        --bootstrap-server localhost:9092 \
        --consumer.config ~/client.properties --from-beginning
    curl -X POST --data-binary "@sink.json" \
        -H "Content-Type: application/json" http://localhost:8083/connectors | jq
    ```

---

## 8. Kokkuvõte — mis täna tähtis

**Connect on olemasolevate süsteemide jaoks.** Oma koodi puutud → producer/consumer API. Võõra süsteemiga ühendud → Connect.

**Sina ei kirjuta koodi, saadad JSON-i.** Koonektor on juba olemas, sina POST-id konfiguratsiooni REST API-le.

**Neli mõistet:** worker on protsess, koonektor koordineerib, ülesanne (task) liigutab andmeid, teisendaja (converter) serialiseerib. Segi ajada = valus silumine.

**Olek elab Kafka teemades**, mitte worker'i kettal. Seepärast on worker'id äravahetatavad ja Connect veataluv.

**Ümberjaotus käivitub worker'i tasemel.** Üksik ülesande krahh ei käivita seda — sellise pead REST API kaudu ise taaskäivitama.

**FileStream on ainult demoks.** Tootmises Debezium, JDBC, Elasticsearch, S3 — Confluent Hubist.

**KRaft, mitte ZooKeeper.** Vanad juhendid alustavad ZK-ga; jäta see rida vahele.

---

## Allikad

### Ametlik dokumentatsioon
| Allikas | URL |
|---|---|
| Apache Kafka Connect | <https://kafka.apache.org/documentation/#connect> |
| Connect REST API | <https://kafka.apache.org/documentation/#connect_rest> |
| Confluent Kafka Connect | <https://docs.confluent.io/platform/current/connect/index.html> |

### Koonektorid ja praktika
| Allikas | URL |
|---|---|
| Confluent Connector Hub | <https://www.confluent.io/hub/> |
| Debezium (CDC) | <https://debezium.io> |
| Connector Developer Guide | <https://docs.confluent.io/platform/current/connect/devguide.html> |
| Demo repo (Proštšajev, OTUS) | <https://github.com/sproshchaev/kafka-for-developers/tree/base/kafka-connect> |

**Versioonid (kontrolli enne kasutust):**

- Kafka: KRaft-režiim, 4.x (ilma ZooKeeperita)
- FileStream-koonektorid: ainult demo/õppe eesmärgil

---

*Järgmine: koonektorite konfiguratsiooni süvitsi — `tasks.max`, converter'id skeemidega ning Debeziumi CDC päris andmebaasist.*
