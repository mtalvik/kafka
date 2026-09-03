# Kafka Connect — Labor

**Kestus:** ~2 tundi (klassis Osad 1–5, lisaülesanded kodus)
**Tase:** Kesktase
**Eeldused:** Teemad, partitsioonid, `kafka-console-consumer` SASL/PLAIN-iga (eelmised päevad). Connecti loeng — worker / konnektor / task / converter, source vs sink, REST API. Terraform teemade haldus `lesson7/gitops` (eelmised päevad).
**Keskkond:** kafka EC2. CloudShellist `~/otus-kafka/` kaustast `./aws-lab.sh ssh kafka`. Broker `localhost:9092`, SASL/PLAIN, principal `bob`. `client.properties` on ec2 kodukaustas (gitignore'is).

---

## 🎯 Õpiväljundid

**Teadmised:**

1. Selgitab, kust Connect oma oleku loeb, kui worker taaskäivitub.
2. Eristab source- ja sink-konfiguratsiooni väljade rolli (`topic` vs `topics`).

**Oskused:**

3. Käivitab Connecti worker'i kafka EC2-l ja kontrollib selle staatust REST API kaudu.
4. Loob faili-source ja faili-sink konnektori ning tõestab, et andmed liiguvad läbi Kafka.
5. Diagnoosib kukkunud konnektori `status`-lõpp-punkti abil ja taaskäivitab selle.

---

## Eeltöö

**Teemad tulevad Terraformist, mitte CLI-st.** Lisa `lesson7/gitops` teemade hulka `connect-configs`, `connect-offsets`, `connect-status` ja `data` (näidised failis `connect-topics.tf`), anna bob'ile neile READ+WRITE ja grupile `connect-demo` READ, siis `terraform apply` (kafka EC2-l, mitte CloudShellis — CloudShell ei näe privaatset broker-IP-d).

Worker'i konf: kopeeri `connect-distributed.properties.example` -> `connect-distributed.properties`, täida bob'i parool.

Andmefail EC2-l:

```bash
mkdir -p ~/data
printf "esimene rida\nteine rida\n" > ~/data/source.csv
```

---

## Osa 1 · Worker püsti, ilma konnektoriteta

> **Millal tööl vaja:** enne kui konnektorist mõtled, pead teadma, et Connect *ise* jookseb ja jõuab broker'ini. Pool tõrkeotsingust on "kas worker üldse elab ja autendib".

Broker käib juba (eelmiste päevade setup). Käivita Connecti worker samale EC2-le, broker'i kõrvale:

```bash
~/kafka/bin/connect-distributed.sh -daemon ~/kafka/config/connect-distributed.properties
```

Anna ~20–30 sekundit ja kontrolli logi ning REST API-t:

```bash
tail -f ~/kafka/logs/connect.log | grep -m1 "Kafka Connect started"
curl http://localhost:8083 | jq
curl http://localhost:8083/connector-plugins | jq '.[].class'
```

💡 **Kui logis `TopicAuthorizationException` või `SaslAuthenticationException`:** worker autentib bob'ina, aga bob'il puuduvad ACL-id olekuteemadele. Kontrolli Terraformi ACL-e ja et olekuteemad on `apply`-tud.

💡 **Kui `curl: (7) couldn't connect`:** worker pole veel valmis või kukkus startimisel. Vaata `~/kafka/logs/connect.log` lõppu.

💭 **Mõtle:** `connector-plugins` loendis on `FileStreamSource` ja `FileStreamSink` olemas, ilma et sa midagi paigaldanuks. Kust nad tulid? Ja miks JDBC-d või Debeziumi seal *ei* ole?

---

## Osa 2 · Source-konnektor

> **Uus siin:** source-konnektor ei oota, et sa käsitsi teemasse produtseeriksid. Ta *ise* loeb allikat (siin faili) ja produtseerib Kafkasse. Sinu töö on ainult konf saata.

Teema `data` on Terraformist juba olemas. Ava teine SSH-terminal ja jää teemat kuulama — nii näed sõnumeid reaalajas:

```bash
~/kafka/bin/kafka-console-consumer.sh --topic data \
  --bootstrap-server localhost:9092 \
  --consumer.config ~/client.properties --from-beginning
```

Esimeses terminalis käivita source:

```bash
curl -X POST --data-binary "@source.json" \
  -H "Content-Type: application/json" http://localhost:8083/connectors | jq
```

Consumer-terminalis peaksid nüüd nägema kahte rida failist. Lisa failile rida ja vaata, kas see ka jõuab:

```bash
echo "kolmas rida" >> ~/data/source.csv
```

💡 **Kui consumer'is midagi ei ilmu:** `curl http://localhost:8083/connectors/load/status | jq`. Kui `state` on `FAILED`, loe `trace`-välja — sagedaseim põhjus on, et `/home/ec2-user/data/source.csv` ei eksisteeri (lõid faili vales kohas) või bob'il puudub WRITE `data`-le.

💭 **Mõtle:** sõnumid tulevad JSON-stringidena, mitte pärisstruktuuriga. Miks? Vaata worker'i converter-ridu ja seosta loengu converter-osaga.

---

## Osa 3 · Sink-konnektor ja terve toru

> **Uus siin:** sink loeb Kafkast ja kirjutab välja. Pane tähele üht erinevust source-ist — sink kasutab välja `topics` (mitmuses), mitte `topic`. See on klassikaline koht, kus konf vaikselt ei tööta.

Ava `sink.json` ja vaata seda source'iga kõrvuti. Käivita sink:

```bash
curl -X POST --data-binary "@sink.json" \
  -H "Content-Type: application/json" http://localhost:8083/connectors | jq
```

Kontrolli väljundfaili:

```bash
cat ~/data/dump.csv
```

Toru on nüüd terve: `source.csv` -> source -> teema `data` -> sink -> `dump.csv`. Lisa lähtefaili veel rida ja jälgi, kuidas see ilma sinu sekkumiseta teise faili jõuab.

💡 **Kui `dump.csv` on tühi, aga Osa 2 consumer nägi sõnumeid:** peaaegu kindlasti kirjutasid `sink.json`-i `"topic"` `"topics"` asemel. Sink startis, aga pole ühelegi teemale tellitud.

💭 **Mõtle:** kui käivitaksid teise sink-konnektori sama teema peale, teise failinimega — kas see saaks samad sõnumid? Miks Kafka disain seda lubab?

---

## Osa 4 · Olek elab Kafkas

> **Millal tööl vaja:** kui worker restardib või kukub, ei tohi konnektor otsast peale hakata ega juba loetud ridu uuesti saata. Kontrollime, kas nihked tõesti Kafkas püsivad.

Vaata olekuteemasid:

```bash
~/kafka/bin/kafka-topics.sh --list \
  --bootstrap-server localhost:9092 \
  --command-config ~/client.properties | grep connect
```

Peata worker, käivita uuesti, vaata kas konnektorid tulevad ise tagasi:

```bash
pkill -f connect-distributed
sleep 5
~/kafka/bin/connect-distributed.sh -daemon ~/kafka/config/connect-distributed.properties
sleep 30
curl http://localhost:8083/connectors | jq
```

Mõlemad — `load` ja `dump` — peaksid ilma sinu sekkumiseta taas nimekirjas olema.

💭 **Mõtle:** sa ei loonud konnektoreid uuesti, aga nad on tagasi. Kust worker teadis, mida käivitada? Seosta loengu lausega "olek elab Kafka teemades, mitte worker'i kettal".

---

## Osa 5 · Kukkunud konnektori diagnoosimine

> **Millal tööl vaja:** üksik task võib kukkuda (allikas kaob, õigused muutuvad) ilma et terve worker sureks. Ümberjaotus seda ei paranda — pead ise sekkuma.

Peata source, vaata staatust:

```bash
curl -X PUT http://localhost:8083/connectors/load/pause
curl http://localhost:8083/connectors/load/status | jq '.connector.state, .tasks[].state'
```

Taaskäivita:

```bash
curl -X PUT http://localhost:8083/connectors/load/resume
curl http://localhost:8083/connectors/load/status | jq '.connector.state, .tasks[].state'
```

💡 **Kui task jääb `FAILED`-iks ka pärast `resume`-t:** `pause`/`resume` ei paranda kukkunud task'i. Selleks on eraldi käsk:
```bash
curl -X POST http://localhost:8083/connectors/load/tasks/0/restart
```

💭 **Mõtle:** miks Connect *ei* taaskäivita kukkunud task'i automaatselt, aga kukkunud worker'i ülesanded jaotab kohe ümber? Mille poolest need kaks olukorda erinevad?

---

## ✅ Lõpukontroll (enesekontroll)

- [ ] `curl http://localhost:8083/connectors` tagastab `["dump","load"]`.
- [ ] Uus rida `~/data/source.csv`-s ilmub mõne sekundiga `~/data/dump.csv`-i.
- [ ] Oskad seletada, miks sink kasutab `topics`, source aga `topic`.
- [ ] Worker'i restardi järel on mõlemad konnektorid ise tagasi.
- [ ] Oskad ühe REST-käsuga taaskäivitada konkreetse task'i.

---

## 🚀 Lisaülesanded

1. **Kaks task'i.** Muuda source `tasks.max` väärtuseks `2` (`PUT /connectors/load/config`). Vaata `status`-ist, mitu task'i tegelikult tekib. Miks FileStreamSource'il rohkem kui üks ei jookse?
2. **Transform.** Lisa source-konf'i SMT, mis lisab igale kirjele teema-nime väljana (`InsertField`). Kontrolli consumer'is, kas väli ilmus.
3. **DLQ.** Uuri, kuidas sink-konnektorile DLQ seadistada (`errors.deadletterqueue.topic.name`), lisa DLQ-teema Terraformi ja mõtle, mis juhtuks katkise sõnumiga ilma selleta.

---

## Veaotsing

| Probleem | Lahendus |
|---|---|
| Worker logis `SaslAuthenticationException` | Bob'i parool worker'i konfis vale, või SASL-read producer/consumer prefiksis puudu. |
| Worker logis `TopicAuthorizationException` | Bob'il puuduvad ACL-id olekuteemadele — kontrolli Terraformi. |
| Konnektor `FAILED`, trace viitab failile | Fail pole EC2-l olemas — kontrolli `~/data/` sisu ja teed konfis. |
| Sink startis, aga `dump.csv` tühi | `sink.json`-is on `topic` `topics` asemel. |
| Olekuteemi ei saa luua / `replication factor` viga | RF>1 üksik-node'il. Kontrolli, et Terraformis on RF=1 ja `*.storage.replication.factor=1` worker'i konfis. |
| Konnektorid kadusid restardi järel | Olekuteemad kustusid või neid polnud — kontrolli, et Terraform lõi `connect-configs/offsets/status`. |

---

## 📚 Allikad

| Allikas | URL | Miks oluline |
|---|---|---|
| Connect REST API | <https://kafka.apache.org/documentation/#connect_rest> | Kõigi lõpp-punktide täisloend |
| FileStream konnektorid | <https://kafka.apache.org/documentation/#connect_development> | Ametlik "need on ainult näited" hoiatus |
| Connect + SASL seadistus | <https://kafka.apache.org/documentation/#connectconfigs> | Worker'i security-parameetrid |
| Single Message Transforms | <https://docs.confluent.io/platform/current/connect/transforms/overview.html> | Lisaülesande 2 jaoks |
