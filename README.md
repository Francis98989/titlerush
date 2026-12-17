# TitleRush

Film- og TV-quiz på norsk der sjeldne svar gir flest poeng. Ti tilfeldige «Nevn en …»-spørsmål, 25 sekunder per spørsmål, og en pikselfigur som går bortover boulevarden etter hvert som poengene øker.

- Alt ligger i `index.html` (spillet og spørsmålene) og `mqtt-room.js` (lobbyer).
- Lobbyer går via gratis, offentlige MQTT-tjenester over WebSocket: public.cloud.shiftr.io (vanlig port 443, slipper gjennom strenge nett), med broker.emqx.io og broker.hivemq.com som reserve. Ingen konto eller egen server trengs. Lobbydata (navn og poeng) er ikke hemmelig og kan i prinsippet leses av andre på tjenesten.
- Siden kan legges ut med GitHub Pages: Settings → Pages → Deploy from a branch → `main` / root.
